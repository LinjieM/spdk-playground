#include "spdk/stdinc.h"

#include "spdk/env.h"
#include "spdk/nvme.h"
#include "spdk/string.h"

#include <getopt.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define IO_SIZE_BYTES 512
#define DEFAULT_MSHR_THREADS 64
#define DEFAULT_QPAIRS 8
#define DEFAULT_QDEPTH 64
#define DEFAULT_RUNTIME_SEC 30
#define DEFAULT_PENDING_DEPTH (DEFAULT_QPAIRS*DEFAULT_QDEPTH*2)
#define DEFAULT_WRITE_PCT 50

/*
 * Set to 0 to disable queue/timing monitor counters.
 * Example: make CFLAGS+='-DENABLE_MONITOR_COUNTERS=0'
 */
#ifndef ENABLE_MONITOR_COUNTERS
#define ENABLE_MONITOR_COUNTERS 0
#endif

#if ENABLE_MONITOR_COUNTERS
#define MONITOR_ADD(counter, value) atomic_fetch_add(&(counter), (value))
#define MONITOR_LOAD(counter) ((uint64_t)atomic_load(&(counter)))
#else
#define MONITOR_ADD(counter, value) do { (void)sizeof(counter); (void)(value); } while (0)
#define MONITOR_LOAD(counter) (0ULL)
#endif

enum workload_type {
	WORKLOAD_RANDREAD = 0,
	WORKLOAD_RANDWRITE,
	WORKLOAD_RANDRW,
};

#define DEFAULT_WORKLOAD WORKLOAD_RANDREAD

struct bench_options {
	int mshr_threads;
	int qpairs;
	int qdepth;
	int runtime_sec;
	int pending_depth;
	int write_pct;
	enum workload_type workload;
	char traddr[SPDK_NVMF_TRADDR_MAX_LEN + 1];
};

struct io_request {
	uint64_t lba;
	bool is_write;
	uint64_t seq;
	uint32_t producer_id;
	TAILQ_ENTRY(io_request) link;
};
TAILQ_HEAD(io_request_head, io_request);

struct request_queue {
	pthread_mutex_t mutex;
	pthread_cond_t not_full;
	struct io_request_head head;
	int depth;
	int capacity;
};

struct qpair_worker;

struct qpair_slot {
	void *buffer;
	struct io_request *request;
	struct qpair_worker *worker;
	int slot_id;
};

// data structure for each qpair worker thread, including the qpair itself, the array of slots for tracking in-flight requests, and a queue for incoming requests assigned to this worker
struct qpair_worker {
	uint32_t worker_id;
	struct spdk_nvme_qpair *qpair;
	pthread_t thread;
	bool thread_started;

	// request queue for communication between dispatcher and this qpair worker thread
	struct request_queue inbound_requests;

	struct qpair_slot *slot_array;
	int *free_slot_ids;
	int free_slot_top;
	atomic_int inflight;

	uint64_t submitted;
	uint64_t completed;
	uint64_t errors;
};

struct producer_thread_arg {
	uint32_t producer_id;
	pthread_t thread;
	bool started;
};

struct bench_context {
	struct bench_options options; // configuration options

	/* following are the nvme ctrlr and namespace related variables */
	struct spdk_nvme_transport_id trid;
	struct spdk_nvme_ctrlr *controller;
	struct spdk_nvme_ns *namespace;
	uint32_t nsid;
	uint32_t lba_size;
	uint32_t lbas_per_io;
	uint64_t max_lba;

	struct request_queue pending_requests;
	struct qpair_worker *qpair_workers;

	pthread_t dispatcher_thread;
	bool dispatcher_started;

	atomic_int active_producers;
	atomic_ullong produced_requests;
	atomic_ullong submit_failures;
	atomic_bool dispatcher_done;
	uint32_t round_robin_start;

	atomic_ullong producer_pending_push_wait_ns;
	atomic_ullong producer_pending_push_calls;
	atomic_ullong dispatcher_pending_empty_polls;
	atomic_ullong dispatcher_route_wait_ns;
	atomic_ullong dispatcher_route_retries;
	atomic_ullong qpair_inbound_empty_polls;
	atomic_ullong qpair_submit_retry_ns;
	atomic_ullong qpair_submit_retries;

	struct timespec start_ts;
	struct timespec end_ts;
};

static struct bench_context global_bench;

static uint64_t
monotonic_time_ns(void)
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static double
seconds_between(const struct timespec *start_ts, const struct timespec *end_ts)
{
	return (double)(end_ts->tv_sec - start_ts->tv_sec) +
	       (double)(end_ts->tv_nsec - start_ts->tv_nsec) / 1e9;
}

static const char *
workload_to_string(enum workload_type workload)
{
	switch (workload) {
	case WORKLOAD_RANDREAD:
		return "randread";
	case WORKLOAD_RANDWRITE:
		return "randwrite";
	case WORKLOAD_RANDRW:
		return "randrw";
	default:
		return "unknown";
	}
}

static void
request_queue_init(struct request_queue *queue, int capacity)
{
	memset(queue, 0, sizeof(*queue));
	pthread_mutex_init(&queue->mutex, NULL);
	pthread_cond_init(&queue->not_full, NULL);
	TAILQ_INIT(&queue->head);
	queue->capacity = capacity;
}

static void
request_queue_destroy(struct request_queue *queue)
{
	struct io_request *request;
	struct io_request *tmp;

	/* Allow safe cleanup on partially initialized paths. */
	if (queue->capacity == 0) {
		return;
	}

	pthread_mutex_lock(&queue->mutex);
	TAILQ_FOREACH_SAFE(request, &queue->head, link, tmp) {
		TAILQ_REMOVE(&queue->head, request, link);
		free(request);
	}
	pthread_mutex_unlock(&queue->mutex);

	pthread_mutex_destroy(&queue->mutex);
	pthread_cond_destroy(&queue->not_full);
}

static void
request_queue_push_blocking(struct request_queue *queue, struct io_request *request)
{
	pthread_mutex_lock(&queue->mutex);
	while (queue->depth >= queue->capacity) {
		pthread_cond_wait(&queue->not_full, &queue->mutex);
	}
	TAILQ_INSERT_TAIL(&queue->head, request, link);
	queue->depth++;
	pthread_mutex_unlock(&queue->mutex);
}

static bool
request_queue_try_push(struct request_queue *queue, struct io_request *request)
{
	bool pushed = false;

	pthread_mutex_lock(&queue->mutex);
	if (queue->depth < queue->capacity) {
		TAILQ_INSERT_TAIL(&queue->head, request, link);
		queue->depth++;
		pushed = true;
	}
	pthread_mutex_unlock(&queue->mutex);

	return pushed;
}

static struct io_request *
request_queue_pop_nonblocking(struct request_queue *queue)
{
	struct io_request *request;

	pthread_mutex_lock(&queue->mutex);
	request = TAILQ_FIRST(&queue->head);
	if (request != NULL) {
		TAILQ_REMOVE(&queue->head, request, link);
		queue->depth--;
		pthread_cond_signal(&queue->not_full);
	}
	pthread_mutex_unlock(&queue->mutex);

	return request;
}

static bool
request_queue_is_empty(struct request_queue *queue)
{
	bool is_empty;

	pthread_mutex_lock(&queue->mutex);
	is_empty = (queue->depth == 0);
	pthread_mutex_unlock(&queue->mutex);

	return is_empty;
}

static bool
parse_workload(const char *text, enum workload_type *workload)
{
	if (strcmp(text, "randread") == 0) {
		*workload = WORKLOAD_RANDREAD;
		return true;
	}
	if (strcmp(text, "randwrite") == 0) {
		*workload = WORKLOAD_RANDWRITE;
		return true;
	}
	if (strcmp(text, "randrw") == 0) {
		*workload = WORKLOAD_RANDRW;
		return true;
	}
	return false;
}

static void
usage(const char *program)
{
	printf("%s [options]\n", program);
	printf("  -a, --traddr <bdf>\n");
	printf("  -m, --mshr-threads <n>\n");
	printf("  -q, --qpairs <n>\n");
	printf("  -d, --qdepth <n>\n");
	printf("  -t, --time <sec>\n");
	printf("  -r, --rw randread|randwrite|randrw\n");
	printf("  -p, --write-pct <0..100>\n");
	printf("  -P, --pending-depth <n>\n");
	printf("  -h, --help\n");
}

static int
parse_args(int argc, char **argv, struct bench_options *options)
{
	int c;
	int long_idx = 0;
	static const struct option long_options[] = {
		{"traddr", required_argument, NULL, 'a'},
		{"mshr-threads", required_argument, NULL, 'm'},
		{"qpairs", required_argument, NULL, 'q'},
		{"qdepth", required_argument, NULL, 'd'},
		{"time", required_argument, NULL, 't'},
		{"rw", required_argument, NULL, 'r'},
		{"write-pct", required_argument, NULL, 'p'},
		{"pending-depth", required_argument, NULL, 'P'},
		{"help", no_argument, NULL, 'h'},
		{0, 0, 0, 0}
	};

	while ((c = getopt_long(argc, argv, "a:m:q:d:t:r:p:P:h", long_options, &long_idx)) != -1) {
		switch (c) {
		case 'a':
			snprintf(options->traddr, sizeof(options->traddr), "%s", optarg);
			break;
		case 'm':
			options->mshr_threads = spdk_strtol(optarg, 10);
			break;
		case 'q':
			options->qpairs = spdk_strtol(optarg, 10);
			break;
		case 'd':
			options->qdepth = spdk_strtol(optarg, 10);
			break;
		case 't':
			options->runtime_sec = spdk_strtol(optarg, 10);
			break;
		case 'r':
			if (!parse_workload(optarg, &options->workload)) {
				fprintf(stderr, "bad --rw: %s\n", optarg);
				return -EINVAL;
			}
			break;
		case 'p':
			options->write_pct = spdk_strtol(optarg, 10);
			break;
		case 'P':
			options->pending_depth = spdk_strtol(optarg, 10);
			break;
		case 'h':
			usage(argv[0]);
			exit(0);
		default:
			usage(argv[0]);
			return -EINVAL;
		}
	}

	if (options->mshr_threads <= 0 || options->qpairs <= 0 || options->qdepth <= 0 ||
	    options->runtime_sec <= 0 || options->pending_depth <= 0 ||
	    options->write_pct < 0 || options->write_pct > 100) {
		return -EINVAL;
	}
	return 0;
}

static bool
probe_cb(void *cb_ctx, const struct spdk_nvme_transport_id *trid, struct spdk_nvme_ctrlr_opts *opts)
{
	struct bench_context *bench = cb_ctx;
	(void)opts;
	if (bench->options.traddr[0] != '\0' && strcmp(bench->options.traddr, trid->traddr) != 0) {
		return false;
	}
	return true;
}

static void
attach_cb(void *cb_ctx, const struct spdk_nvme_transport_id *trid,
	  struct spdk_nvme_ctrlr *ctrlr, const struct spdk_nvme_ctrlr_opts *opts)
{
	struct bench_context *bench = cb_ctx;
	uint32_t nsid;
	(void)trid;
	(void)opts;

	if (bench->controller != NULL) {
		return;
	}
	bench->controller = ctrlr;
	for (nsid = spdk_nvme_ctrlr_get_first_active_ns(ctrlr); nsid != 0;
	     nsid = spdk_nvme_ctrlr_get_next_active_ns(ctrlr, nsid)) {
		bench->namespace = spdk_nvme_ctrlr_get_ns(ctrlr, nsid);
		if (bench->namespace != NULL && spdk_nvme_ns_is_active(bench->namespace)) {
			bench->nsid = nsid;
			break;
		}
	}
}

static int
setup_nvme(struct bench_context *bench)
{
	int rc;

	spdk_nvme_trid_populate_transport(&bench->trid, SPDK_NVME_TRANSPORT_PCIE);
	snprintf(bench->trid.subnqn, sizeof(bench->trid.subnqn), "%s", SPDK_NVMF_DISCOVERY_NQN);

	rc = spdk_nvme_probe(&bench->trid, bench, probe_cb, attach_cb, NULL);
	if (rc != 0 || bench->controller == NULL || bench->namespace == NULL) {
		return -ENODEV;
	}

	bench->lba_size = spdk_nvme_ns_get_sector_size(bench->namespace);
	if (bench->lba_size == 0 || (IO_SIZE_BYTES % bench->lba_size) != 0) {
		return -EINVAL;
	}

	bench->lbas_per_io = IO_SIZE_BYTES / bench->lba_size;
	if (spdk_nvme_ns_get_num_sectors(bench->namespace) <= bench->lbas_per_io) {
		return -EINVAL;
	}
	bench->max_lba = spdk_nvme_ns_get_num_sectors(bench->namespace) - bench->lbas_per_io;
	return 0;
}

static void
io_complete(void *arg, const struct spdk_nvme_cpl *cpl)
{
	struct qpair_slot *slot = arg;
	struct qpair_worker *worker = slot->worker;

	if (spdk_nvme_cpl_is_error(cpl)) {
		worker->errors++;
	}
	worker->completed++;
	atomic_fetch_sub(&worker->inflight, 1);

	free(slot->request);
	slot->request = NULL;
	worker->free_slot_ids[worker->free_slot_top++] = slot->slot_id;
}

static int
alloc_qpairs(struct bench_context *bench)
{
	int worker_idx;
	int slot_idx;

	bench->qpair_workers = calloc(bench->options.qpairs, sizeof(*bench->qpair_workers));
	if (bench->qpair_workers == NULL) {
		return -ENOMEM;
	}

	for (worker_idx = 0; worker_idx < bench->options.qpairs; worker_idx++) {
		struct qpair_worker *worker = &bench->qpair_workers[worker_idx];
		struct spdk_nvme_io_qpair_opts qpair_opts;

		worker->worker_id = (uint32_t)worker_idx;
		worker->thread_started = false;
		request_queue_init(&worker->inbound_requests, bench->options.qdepth);
		worker->slot_array = calloc(bench->options.qdepth, sizeof(*worker->slot_array));
		worker->free_slot_ids = calloc(bench->options.qdepth, sizeof(*worker->free_slot_ids));
		if (worker->slot_array == NULL || worker->free_slot_ids == NULL) {
			return -ENOMEM;
		}

		spdk_nvme_ctrlr_get_default_io_qpair_opts(bench->controller, &qpair_opts, sizeof(qpair_opts));
		qpair_opts.io_queue_size = (uint16_t)(bench->options.qdepth);
		worker->qpair = spdk_nvme_ctrlr_alloc_io_qpair(bench->controller, &qpair_opts, sizeof(qpair_opts));
		if (worker->qpair == NULL) {
			return -ENOMEM;
		}

		worker->free_slot_top = bench->options.qdepth;
		for (slot_idx = 0; slot_idx < bench->options.qdepth; slot_idx++) {
			worker->slot_array[slot_idx].buffer = spdk_zmalloc(IO_SIZE_BYTES, IO_SIZE_BYTES, NULL,
								   SPDK_ENV_NUMA_ID_ANY, SPDK_MALLOC_DMA);
			if (worker->slot_array[slot_idx].buffer == NULL) {
				return -ENOMEM;
			}
			worker->slot_array[slot_idx].worker = worker;
			worker->slot_array[slot_idx].slot_id = slot_idx;
			worker->free_slot_ids[slot_idx] = slot_idx;
		}
	}

	return 0;
}

static void
free_qpairs(struct bench_context *bench)
{
	int worker_idx;
	int slot_idx;

	if (bench->qpair_workers == NULL) {
		return;
	}

	for (worker_idx = 0; worker_idx < bench->options.qpairs; worker_idx++) {
		struct qpair_worker *worker = &bench->qpair_workers[worker_idx];

		if (worker->qpair != NULL) {
			spdk_nvme_ctrlr_free_io_qpair(worker->qpair);
		}

		for (slot_idx = 0; slot_idx < bench->options.qdepth; slot_idx++) {
			if (worker->slot_array != NULL) {
				if (worker->slot_array[slot_idx].buffer != NULL) {
					spdk_free(worker->slot_array[slot_idx].buffer);
				}
				if (worker->slot_array[slot_idx].request != NULL) {
					free(worker->slot_array[slot_idx].request);
				}
			}
		}

		free(worker->slot_array);
		free(worker->free_slot_ids);
		request_queue_destroy(&worker->inbound_requests);
	}

	free(bench->qpair_workers);
	bench->qpair_workers = NULL;
}

static int
pick_qpair_for_request(struct bench_context *bench, struct io_request *request)
{
	int i;
	uint32_t start = bench->round_robin_start;

	for (i = 0; i < bench->options.qpairs; i++) {
		uint32_t idx = (start + (uint32_t)i) % (uint32_t)bench->options.qpairs;
		if (request_queue_try_push(&bench->qpair_workers[idx].inbound_requests, request)) {
			bench->round_robin_start = idx + 1;
			return 0;
		}
	}

	return -EAGAIN;
}

static void *
producer_main(void *arg)
{
	struct producer_thread_arg *producer_arg = arg;
	unsigned int seed = (unsigned int)time(NULL) ^ (producer_arg->producer_id * 0x9e3779b1u);
	uint64_t seq = 0;

	for (;;) {
		struct timespec now;
		double elapsed;
		struct io_request *request;

		clock_gettime(CLOCK_MONOTONIC, &now);
		elapsed = seconds_between(&global_bench.start_ts, &now);
		if (elapsed >= (double)global_bench.options.runtime_sec) {
			break;
		}

		request = calloc(1, sizeof(*request));
		if (request == NULL) {
			continue;
		}

		request->lba = (((uint64_t)rand_r(&seed) << 31) ^ (uint64_t)rand_r(&seed)) % (global_bench.max_lba + 1);
		request->seq = seq++;
		request->producer_id = producer_arg->producer_id;

		if (global_bench.options.workload == WORKLOAD_RANDREAD) {
			request->is_write = false;
		} else if (global_bench.options.workload == WORKLOAD_RANDWRITE) {
			request->is_write = true;
		} else {
			request->is_write = (rand_r(&seed) % 100) < global_bench.options.write_pct;
		}

		{
			uint64_t t0 = monotonic_time_ns();
			request_queue_push_blocking(&global_bench.pending_requests, request);
			MONITOR_ADD(global_bench.producer_pending_push_wait_ns, monotonic_time_ns() - t0);
			MONITOR_ADD(global_bench.producer_pending_push_calls, 1);
		}
		atomic_fetch_add(&global_bench.produced_requests, 1);
	}

	atomic_fetch_sub(&global_bench.active_producers, 1);
	return NULL;
}

static void *
dispatcher_main(void *arg)
{
	(void)arg;

	for (;;) {
		struct io_request *request;

		if (atomic_load(&global_bench.active_producers) == 0 &&
		    request_queue_is_empty(&global_bench.pending_requests)) {
			break;
		}

		request = request_queue_pop_nonblocking(&global_bench.pending_requests);
		if (request == NULL) {
			MONITOR_ADD(global_bench.dispatcher_pending_empty_polls, 1);
			usleep(20);
			continue;
		}

		{
			uint64_t t0 = monotonic_time_ns();
			while (pick_qpair_for_request(&global_bench, request) != 0) {
				MONITOR_ADD(global_bench.dispatcher_route_retries, 1);
				usleep(10);
			}
			MONITOR_ADD(global_bench.dispatcher_route_wait_ns, monotonic_time_ns() - t0);
		}
	}

	atomic_store(&global_bench.dispatcher_done, true);
	return NULL;
}

static void *
qpair_main(void *arg)
{
	struct qpair_worker *worker = arg;
	struct io_request *pending_request = NULL;

	for (;;) {
		spdk_nvme_qpair_process_completions(worker->qpair, 0);

		if (pending_request == NULL) {
			pending_request = request_queue_pop_nonblocking(&worker->inbound_requests);
			if (pending_request == NULL) {
				MONITOR_ADD(global_bench.qpair_inbound_empty_polls, 1);
			}
		}

		if (pending_request != NULL && worker->free_slot_top > 0) {
			int slot_id = worker->free_slot_ids[--worker->free_slot_top];
			struct qpair_slot *slot = &worker->slot_array[slot_id];
			int rc;
			uint64_t t0 = monotonic_time_ns();

			slot->request = pending_request;

			if (pending_request->is_write) {
				rc = spdk_nvme_ns_cmd_write(global_bench.namespace, worker->qpair, slot->buffer,
						    pending_request->lba, global_bench.lbas_per_io,
						    io_complete, slot, 0);
			} else {
				rc = spdk_nvme_ns_cmd_read(global_bench.namespace, worker->qpair, slot->buffer,
						   pending_request->lba, global_bench.lbas_per_io,
						   io_complete, slot, 0);
			}

			if (rc == 0) {
				worker->submitted++;
				atomic_fetch_add(&worker->inflight, 1);
				pending_request = NULL;
			} else {
				slot->request = NULL;
				worker->free_slot_ids[worker->free_slot_top++] = slot_id;
				atomic_fetch_add(&global_bench.submit_failures, 1);
				MONITOR_ADD(global_bench.qpair_submit_retries, 1);
				MONITOR_ADD(global_bench.qpair_submit_retry_ns, monotonic_time_ns() - t0);
				usleep(5);
			}
		}

		if (atomic_load(&global_bench.dispatcher_done) &&
		    request_queue_is_empty(&worker->inbound_requests) &&
		    pending_request == NULL &&
		    atomic_load(&worker->inflight) == 0) {
			break;
		}

		if (pending_request == NULL) {
			usleep(5);
		}
	}

	return NULL;
}

int
main(int argc, char **argv)
{
	struct spdk_env_opts env_opts;
	struct producer_thread_arg *producer_args = NULL;
	int rc = 0;
	int i;
	int qpair_threads_started = 0;
	struct spdk_nvme_detach_ctx *detach_ctx = NULL;

	memset(&global_bench, 0, sizeof(global_bench));
	global_bench.options.mshr_threads = DEFAULT_MSHR_THREADS;
	global_bench.options.qpairs = DEFAULT_QPAIRS;
	global_bench.options.qdepth = DEFAULT_QDEPTH;
	global_bench.options.runtime_sec = DEFAULT_RUNTIME_SEC;
	global_bench.options.pending_depth = DEFAULT_PENDING_DEPTH;
	global_bench.options.write_pct = DEFAULT_WRITE_PCT;
	global_bench.options.workload = DEFAULT_WORKLOAD;
	global_bench.options.traddr[0] = '\0';

	if (parse_args(argc, argv, &global_bench.options) != 0) {
		usage(argv[0]);
		return 1;
	}
	printf("Args: traddr=%s mshr=%d qpairs=%d qdepth=%d runtime=%ds pending=%d workload=%s write_pct=%d\n",
	       global_bench.options.traddr[0] ? global_bench.options.traddr : "(first)",
	       global_bench.options.mshr_threads,
	       global_bench.options.qpairs,
	       global_bench.options.qdepth,
	       global_bench.options.runtime_sec,
	       global_bench.options.pending_depth,
	       workload_to_string(global_bench.options.workload),
	       global_bench.options.write_pct);

	spdk_env_opts_init(&env_opts);
	env_opts.name = "run_microbench";
	env_opts.opts_size = sizeof(env_opts);
	if (spdk_env_init(&env_opts) < 0) {
		return 1;
	}

	if (setup_nvme(&global_bench) != 0 || alloc_qpairs(&global_bench) != 0) {
		rc = 1;
		goto out;
	}

	request_queue_init(&global_bench.pending_requests, global_bench.options.pending_depth);
	atomic_store(&global_bench.active_producers, global_bench.options.mshr_threads);
	atomic_store(&global_bench.produced_requests, 0);
	atomic_store(&global_bench.submit_failures, 0);
	atomic_store(&global_bench.dispatcher_done, false);
	global_bench.round_robin_start = 0;

	producer_args = calloc(global_bench.options.mshr_threads, sizeof(*producer_args));
	if (producer_args == NULL) {
		rc = 1;
		goto out;
	}

	clock_gettime(CLOCK_MONOTONIC, &global_bench.start_ts);

	for (i = 0; i < global_bench.options.qpairs; i++) {
		if (pthread_create(&global_bench.qpair_workers[i].thread, NULL,
				   qpair_main, &global_bench.qpair_workers[i]) != 0) {
			rc = 1;
			goto out;
		}
		global_bench.qpair_workers[i].thread_started = true;
		qpair_threads_started++;
	}

	if (pthread_create(&global_bench.dispatcher_thread, NULL, dispatcher_main, NULL) != 0) {
		rc = 1;
		goto out;
	}
	global_bench.dispatcher_started = true;

	for (i = 0; i < global_bench.options.mshr_threads; i++) {
		producer_args[i].producer_id = (uint32_t)i;
		if (pthread_create(&producer_args[i].thread, NULL, producer_main, &producer_args[i]) != 0) {
			atomic_store(&global_bench.active_producers, i);
			global_bench.options.mshr_threads = i;
			break;
		}
		producer_args[i].started = true;
	}

	for (i = 0; i < global_bench.options.mshr_threads; i++) {
		if (producer_args[i].started) {
			pthread_join(producer_args[i].thread, NULL);
			producer_args[i].started = false;
		}
	}

	if (global_bench.dispatcher_started) {
		pthread_join(global_bench.dispatcher_thread, NULL);
		global_bench.dispatcher_started = false;
	}

	for (i = 0; i < global_bench.options.qpairs; i++) {
		if (global_bench.qpair_workers[i].thread_started) {
			pthread_join(global_bench.qpair_workers[i].thread, NULL);
			global_bench.qpair_workers[i].thread_started = false;
		}
	}
	qpair_threads_started = 0;

	clock_gettime(CLOCK_MONOTONIC, &global_bench.end_ts);

	{
		double runtime_sec = seconds_between(&global_bench.start_ts, &global_bench.end_ts);
		double runtime_ms = runtime_sec * 1000.0;
		uint64_t completed = 0;
		uint64_t errors = 0;

		#if ENABLE_MONITOR_COUNTERS
		double producer_push_wait_ms;
		double dispatcher_route_wait_ms;
		double qpair_submit_retry_wait_ms;
		#endif

		for (i = 0; i < global_bench.options.qpairs; i++) {
			completed += global_bench.qpair_workers[i].completed;
			errors += global_bench.qpair_workers[i].errors;
		}
		
		#if ENABLE_MONITOR_COUNTERS
		producer_push_wait_ms = (double)MONITOR_LOAD(global_bench.producer_pending_push_wait_ns) / 1e6;
		dispatcher_route_wait_ms = (double)MONITOR_LOAD(global_bench.dispatcher_route_wait_ns) / 1e6;
		qpair_submit_retry_wait_ms = (double)MONITOR_LOAD(global_bench.qpair_submit_retry_ns) / 1e6;
		#endif

		printf("runtime: %.2lfs, completed=%" PRIu64 " errors=%" PRIu64 " iops=%.2f bw=%.2f MiB/s\n",
			   runtime_sec,
		       completed, errors,
		       completed / runtime_sec,
		       (completed * (double)IO_SIZE_BYTES) / (1024.0 * 1024.0 * runtime_sec));
		#if ENABLE_MONITOR_COUNTERS
		printf("QueueStats: prod_push_wait=%.3f ms (%.2f%%, %" PRIu64 " pushes), "
		       "disp_empty_polls=%" PRIu64 ", disp_route_wait=%.3f ms (%.2f%%, retries=%" PRIu64 "), "
		       "qpair_empty_polls=%" PRIu64 ", qpair_submit_retry_wait=%.3f ms (%.2f%%, retries=%" PRIu64 ")\n",
		       producer_push_wait_ms,
		       runtime_ms > 0.0 ? (producer_push_wait_ms * 100.0 / runtime_ms) : 0.0,
		       MONITOR_LOAD(global_bench.producer_pending_push_calls),
		       MONITOR_LOAD(global_bench.dispatcher_pending_empty_polls),
		       dispatcher_route_wait_ms,
		       runtime_ms > 0.0 ? (dispatcher_route_wait_ms * 100.0 / runtime_ms) : 0.0,
		       MONITOR_LOAD(global_bench.dispatcher_route_retries),
		       MONITOR_LOAD(global_bench.qpair_inbound_empty_polls),
		       qpair_submit_retry_wait_ms,
		       runtime_ms > 0.0 ? (qpair_submit_retry_wait_ms * 100.0 / runtime_ms) : 0.0,
		       MONITOR_LOAD(global_bench.qpair_submit_retries));
		#endif
	}

out:
	if (producer_args != NULL) {
		for (i = 0; i < global_bench.options.mshr_threads; i++) {
			if (producer_args[i].started) {
				pthread_join(producer_args[i].thread, NULL);
				producer_args[i].started = false;
			}
		}
		free(producer_args);
	}

	if (global_bench.dispatcher_started) {
		pthread_join(global_bench.dispatcher_thread, NULL);
		global_bench.dispatcher_started = false;
	} else {
		atomic_store(&global_bench.dispatcher_done, true);
	}

	for (i = 0; i < qpair_threads_started; i++) {
		if (global_bench.qpair_workers[i].thread_started) {
			pthread_join(global_bench.qpair_workers[i].thread, NULL);
			global_bench.qpair_workers[i].thread_started = false;
		}
	}

	if (global_bench.pending_requests.capacity > 0) {
		request_queue_destroy(&global_bench.pending_requests);
	}
	free_qpairs(&global_bench);

	if (global_bench.controller != NULL) {
		spdk_nvme_detach_async(global_bench.controller, &detach_ctx);
	}
	if (detach_ctx != NULL) {
		spdk_nvme_detach_poll(detach_ctx);
	}

	spdk_env_fini();

	return rc;
}
