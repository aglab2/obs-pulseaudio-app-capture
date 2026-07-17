/*
Copyright (C) 2021 by Joshua Wong <jbwong05@gmail.com>

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation, either version 2 of the License, or
(at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with this program.  If not, see <http://www.gnu.org/licenses/>.
*/

#include <pthread.h>

#include <pulse/thread-mainloop.h>

#include <util/base.h>
#include <obs.h>

#include "pulse-wrapper.h"

/* global data */
static uint_fast32_t pulse_refs = 0;
static pthread_mutex_t pulse_mutex = PTHREAD_MUTEX_INITIALIZER;
static pa_threaded_mainloop *pulse_mainloop = NULL;
static pa_context *pulse_context = NULL;

struct pulse_task {
	pulse_task_cb_t cb;
	void *userdata;
	bool important;
	struct pulse_task *next;
};

static pthread_t pulse_task_thread;
static pthread_mutex_t pulse_task_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t pulse_task_cond = PTHREAD_COND_INITIALIZER;
static struct pulse_task *pulse_task_head = NULL;
static struct pulse_task *pulse_task_tail = NULL;
static bool pulse_task_stop = false;
static bool pulse_task_thread_started = false;

static void *pulse_task_worker(void *unused)
{
	UNUSED_PARAMETER(unused);

	for (;;) {
		pthread_mutex_lock(&pulse_task_mutex);
		while (!pulse_task_stop && pulse_task_head == NULL)
			pthread_cond_wait(&pulse_task_cond, &pulse_task_mutex);

		bool stopping = pulse_task_stop;
		if (stopping && pulse_task_head == NULL) {
			pthread_mutex_unlock(&pulse_task_mutex);
			break;
		}

		// Eat task from the queue
		struct pulse_task *task = pulse_task_head;
		{
			pulse_task_head = task->next;
			if (pulse_task_head == NULL)
				pulse_task_tail = NULL;
		}

		pthread_mutex_unlock(&pulse_task_mutex);

		// Barrier tasks must always be completed to avoid deadlocks, even if the thread is stopping
		if (task->important || !stopping) {
			task->cb(task->userdata);
		}

		bfree(task);
	}

	return NULL;
}

static void pulse_start_task_thread()
{
	pulse_task_stop = false;
	pulse_task_head = NULL;
	pulse_task_tail = NULL;

	pthread_create(&pulse_task_thread, NULL, pulse_task_worker, NULL);
	pulse_task_thread_started = true;
}

static void pulse_stop_task_thread()
{
	if (!pulse_task_thread_started)
		return;

	pthread_mutex_lock(&pulse_task_mutex);
	pulse_task_stop = true;
	pthread_cond_signal(&pulse_task_cond);
	pthread_mutex_unlock(&pulse_task_mutex);

	pthread_join(pulse_task_thread, NULL);
	pulse_task_thread_started = false;

	while (pulse_task_head != NULL) {
		struct pulse_task *task = pulse_task_head;
		pulse_task_head = task->next;
		bfree(task);
	}
	pulse_task_tail = NULL;
}

/**
 * context status change callback
 *
 * @todo this is currently a noop, we want to reconnect here if the connection
 *       is lost ...
 */
static void pulse_context_state_changed(pa_context *c, void *userdata)
{
	UNUSED_PARAMETER(userdata);
	UNUSED_PARAMETER(c);

	pulse_signal(0);
}

/**
 * get the default properties
 */
static pa_proplist *pulse_properties()
{
	pa_proplist *p = pa_proplist_new();

	pa_proplist_sets(p, PA_PROP_APPLICATION_NAME, "OBS");
	pa_proplist_sets(p, PA_PROP_APPLICATION_ICON_NAME, "obs");
	pa_proplist_sets(p, PA_PROP_MEDIA_ROLE, "production");

	return p;
}

/**
 * Initialize the pulse audio context with properties and callback
 */
static void pulse_init_context()
{
	pulse_lock();

	pa_proplist *p = pulse_properties();
	pulse_context = pa_context_new_with_proplist(
		pa_threaded_mainloop_get_api(pulse_mainloop), "OBS", p);

	pa_context_set_state_callback(pulse_context,
				      pulse_context_state_changed, NULL);

	pa_context_connect(pulse_context, NULL, PA_CONTEXT_NOAUTOSPAWN, NULL);
	pa_proplist_free(p);

	pulse_unlock();
}

/**
 * wait for context to be ready
 */
static int_fast32_t pulse_context_ready()
{
	pulse_lock();

	if (!PA_CONTEXT_IS_GOOD(pa_context_get_state(pulse_context))) {
		pulse_unlock();
		return -1;
	}

	while (pa_context_get_state(pulse_context) != PA_CONTEXT_READY)
		pulse_wait();

	pulse_unlock();
	return 0;
}

int_fast32_t pulse_init()
{
	pthread_mutex_lock(&pulse_mutex);

	if (pulse_refs == 0) {
		pulse_mainloop = pa_threaded_mainloop_new();
		pa_threaded_mainloop_start(pulse_mainloop);

		pulse_init_context();
		pulse_start_task_thread();
	}

	pulse_refs++;

	pthread_mutex_unlock(&pulse_mutex);

	return 0;
}

void pulse_unref()
{
	pthread_mutex_lock(&pulse_mutex);

	if (--pulse_refs == 0) {
		pulse_stop_task_thread();

		pulse_lock();
		if (pulse_context != NULL) {
			pa_context_disconnect(pulse_context);
			pa_context_unref(pulse_context);
			pulse_context = NULL;
		}
		pulse_unlock();

		if (pulse_mainloop != NULL) {
			pa_threaded_mainloop_stop(pulse_mainloop);
			pa_threaded_mainloop_free(pulse_mainloop);
			pulse_mainloop = NULL;
		}
	}

	pthread_mutex_unlock(&pulse_mutex);
}

void pulse_lock()
{
	pa_threaded_mainloop_lock(pulse_mainloop);
}

void pulse_unlock()
{
	pa_threaded_mainloop_unlock(pulse_mainloop);
}

void pulse_wait()
{
	pa_threaded_mainloop_wait(pulse_mainloop);
}

void pulse_signal(int wait_for_accept)
{
	pa_threaded_mainloop_signal(pulse_mainloop, wait_for_accept);
}

void pulse_accept()
{
	pa_threaded_mainloop_accept(pulse_mainloop);
}

int_fast32_t pulse_get_client_info_list(pa_client_info_cb_t cb, void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op =
		pa_context_get_client_info_list(pulse_context, cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

int_fast32_t pulse_get_source_info_by_idx(pa_source_info_cb_t cb, uint32_t idx,
					  void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op = pa_context_get_source_info_by_index(
		pulse_context, idx, cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

int_fast32_t pulse_get_source_info_by_name(pa_source_info_cb_t cb,
					   const char *name, void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op = pa_context_get_source_info_by_name(
		pulse_context, name, cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

int_fast32_t pulse_get_server_info(pa_server_info_cb_t cb, void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op =
		pa_context_get_server_info(pulse_context, cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();
	return 0;
}

pa_stream *pulse_stream_new(const char *name, const pa_sample_spec *ss,
			    const pa_channel_map *map)
{
	if (pulse_context_ready() < 0)
		return NULL;

	pulse_lock();

	pa_proplist *p = pulse_properties();
	pa_stream *s =
		pa_stream_new_with_proplist(pulse_context, name, ss, map, p);
	pa_proplist_free(p);

	pulse_unlock();
	return s;
}

int_fast32_t pulse_get_sink_input_info_list(pa_sink_input_info_cb_t cb,
					    void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op = pa_context_get_sink_input_info_list(pulse_context,
							       cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

int_fast32_t pulse_get_sink_info_list(pa_sink_info_cb_t cb, void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op =
		pa_context_get_sink_info_list(pulse_context, cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

int_fast32_t pulse_get_sink_name_by_index(uint32_t idx, pa_sink_info_cb_t cb,
					  void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op = pa_context_get_sink_info_by_index(pulse_context, idx,
							     cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

int_fast32_t pulse_load_new_module(const char *name, const char *argument,
				   pa_context_index_cb_t cb, void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op = pa_context_load_module(pulse_context, name, argument,
						  cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

int_fast32_t pulse_get_sink_list(pa_sink_info_cb_t cb, void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op =
		pa_context_get_sink_info_list(pulse_context, cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

int_fast32_t pulse_move_sink_input(uint32_t sink_input_idx,
				   uint32_t new_sink_idx,
				   pa_context_success_cb_t cb, void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op = pa_context_move_sink_input_by_index(
		pulse_context, sink_input_idx, new_sink_idx, cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

int_fast32_t pulse_unload_module(uint32_t idx, pa_context_success_cb_t cb,
				 void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	pa_operation *op =
		pa_context_unload_module(pulse_context, idx, cb, userdata);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	return 0;
}

static void subscribe_cb(pa_context *c, int success, void *userdata)
{
	UNUSED_PARAMETER(c);

	bool *result = (bool *)userdata;
	*result = success != 0;
	pulse_signal(0);
}

int_fast32_t pulse_subscribe_events(pa_context_subscribe_cb_t cb,
				    void *userdata)
{
	if (pulse_context_ready() < 0)
		return -1;

	pulse_lock();

	bool success = true;

	pa_operation *op = pa_context_subscribe(
		pulse_context,
		PA_SUBSCRIPTION_MASK_SINK_INPUT | PA_SUBSCRIPTION_MASK_SINK,
		subscribe_cb, &success);
	if (!op) {
		pulse_unlock();
		return -1;
	}
	while (pa_operation_get_state(op) == PA_OPERATION_RUNNING)
		pulse_wait();
	pa_operation_unref(op);

	pulse_unlock();

	if (success) {
		if (pulse_context_ready() < 0)
			return -1;

		pulse_lock();

		pa_context_set_subscribe_callback(pulse_context, cb, userdata);

		pulse_unlock();
	}

	return 0;
}

static void pulse_submit_task_impl(pulse_task_cb_t cb, void *userdata, bool important)
{
	struct pulse_task *task = bzalloc(sizeof(struct pulse_task));
	task->cb = cb;
	task->userdata = userdata;
	task->important = important;
	task->next = NULL;

	pthread_mutex_lock(&pulse_task_mutex);
	if (pulse_task_tail != NULL)
		pulse_task_tail->next = task;
	else
		pulse_task_head = task;
	pulse_task_tail = task;

	pthread_cond_signal(&pulse_task_cond);
	pthread_mutex_unlock(&pulse_task_mutex);
}

void pulse_submit_task(pulse_task_cb_t cb, void *userdata)
{
	pulse_submit_task_impl(cb, userdata, false);
}

struct barrier_block {
	bool done;
	pthread_mutex_t barrier_mutex;
	pthread_cond_t barrier_cond;
};

static void barrier_cb(struct barrier_block *block)
{
	pthread_mutex_lock(&block->barrier_mutex);
	block->done = true;
	pthread_cond_signal(&block->barrier_cond);
	pthread_mutex_unlock(&block->barrier_mutex);
}

void pulse_submit_barrier()
{
	struct barrier_block block;

	block.done = false;
	pthread_mutex_init(&block.barrier_mutex, NULL);
	pthread_cond_init(&block.barrier_cond, NULL);

	pulse_submit_task_impl((pulse_task_cb_t)barrier_cb, &block, true);

	pthread_mutex_lock(&block.barrier_mutex);
	while (!block.done)
		pthread_cond_wait(&block.barrier_cond, &block.barrier_mutex);
	pthread_mutex_unlock(&block.barrier_mutex);

	pthread_cond_destroy(&block.barrier_cond);
	pthread_mutex_destroy(&block.barrier_mutex);
}
