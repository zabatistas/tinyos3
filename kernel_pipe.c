
#include "tinyos.h"
#include "kernel_pipe.h"
#include "kernel_cc.h"
#include "kernel_streams.h"
#include "util.h"


static int pipe_read_error(void* pipecb_t, char* buf, unsigned int n)
{
  return -1;
}

static int pipe_write_error(void* pipecb_t, const char* buf, unsigned int n)
{
  return -1;
}

static file_ops reader_file_ops = {
  .Open = NULL,
  .Read = pipe_read,
  .Write = pipe_write_error,
  .Close = pipe_reader_close
};

static file_ops writer_file_ops = {
  .Open = NULL,
  .Read = pipe_read_error,
  .Write = pipe_write,
  .Close = pipe_writer_close
};


pipe_cb* pipe_init(FCB* reader, FCB* writer)
{
  pipe_cb* pipe = (pipe_cb*)xmalloc(sizeof(pipe_cb));
  pipe->reader = reader;
  pipe->writer = writer;
  pipe->has_space = COND_INIT;
  pipe->has_data = COND_INIT;
  pipe->w_position = 0;
  pipe->r_position = 0;
  pipe->size = 0;
  pipe->refcount = 2; /* One reference per open end (reader + writer) */
  return pipe;
}


int pipe_write(void* pipecb_t, const char* buf, unsigned int n)
{
  pipe_cb* pipe = (pipe_cb*)pipecb_t;

  if (pipe == NULL || pipe->writer == NULL || pipe->reader == NULL)
    return -1;
  if (n == 0)
    return 0;
  if (buf == NULL)
    return -1;

  pipe->refcount++;

  while (pipe->size == PIPE_BUFFER_SIZE && pipe->reader != NULL && pipe->writer != NULL) {
    kernel_wait(&pipe->has_space, SCHED_PIPE);
  }

  int written = -1;
  if (pipe->reader != NULL && pipe->writer != NULL) {
    unsigned int free_space = (unsigned int)(PIPE_BUFFER_SIZE - pipe->size);
    unsigned int to_write = (n < free_space) ? n : free_space;
    unsigned int first_chunk = (unsigned int)(PIPE_BUFFER_SIZE - pipe->w_position);
    if (first_chunk > to_write)
      first_chunk = to_write;

    memcpy(&pipe->BUFFER[pipe->w_position], buf, first_chunk);
    if (to_write > first_chunk) {
      memcpy(&pipe->BUFFER[0], buf + first_chunk, to_write - first_chunk);
    }

    pipe->w_position = (pipe->w_position + (int)to_write) % PIPE_BUFFER_SIZE;
    pipe->size += (int)to_write;
    written = (int)to_write;

    kernel_broadcast(&pipe->has_data);
  }

  pipe->refcount--;
  if (pipe->refcount == 0)
    free(pipe);

  return written;
}


int pipe_read(void* pipecb_t, char* buf, unsigned int n)
{
  pipe_cb* pipe = (pipe_cb*)pipecb_t;

  if (pipe == NULL || pipe->reader == NULL)
    return -1;
  if (n == 0)
    return 0;
  if (buf == NULL)
    return -1;

  pipe->refcount++;

  while (pipe->size == 0 && pipe->writer != NULL && pipe->reader != NULL) {
    kernel_wait(&pipe->has_data, SCHED_PIPE);
  }

  int bytes_read;
  if (pipe->reader == NULL) {
    bytes_read = -1;
  } else if (pipe->size == 0) {
    /* Writer closed and buffer is drained -> EOF */
    bytes_read = 0;
  } else {
    unsigned int avail = (unsigned int)pipe->size;
    unsigned int to_read = (n < avail) ? n : avail;
    unsigned int first_chunk = (unsigned int)(PIPE_BUFFER_SIZE - pipe->r_position);
    if (first_chunk > to_read)
      first_chunk = to_read;

    memcpy(buf, &pipe->BUFFER[pipe->r_position], first_chunk);
    if (to_read > first_chunk) {
      memcpy(buf + first_chunk, &pipe->BUFFER[0], to_read - first_chunk);
    }

    pipe->r_position = (pipe->r_position + (int)to_read) % PIPE_BUFFER_SIZE;
    pipe->size -= (int)to_read;
    bytes_read = (int)to_read;

    kernel_broadcast(&pipe->has_space);
  }

  pipe->refcount--;
  if (pipe->refcount == 0)
    free(pipe);

  return bytes_read;
}


int pipe_writer_close(void* _pipecb)
{
  pipe_cb* pipe = (pipe_cb*)_pipecb;
  if (pipe == NULL)
    return -1;

  if (pipe->writer != NULL) {
    pipe->writer = NULL;
    pipe->refcount--;
    kernel_broadcast(&pipe->has_data);
    kernel_broadcast(&pipe->has_space);
    if (pipe->refcount == 0)
      free(pipe);
  }

  return 0;
}


int pipe_reader_close(void* _pipecb)
{
  pipe_cb* pipe = (pipe_cb*)_pipecb;
  if (pipe == NULL)
    return -1;

  if (pipe->reader != NULL) {
    pipe->reader = NULL;
    pipe->refcount--;
    kernel_broadcast(&pipe->has_space);
    kernel_broadcast(&pipe->has_data);
    if (pipe->refcount == 0)
      free(pipe);
  }

  return 0;
}


int sys_Pipe(pipe_t* pipe)
{
  if (pipe == NULL)
    return -1;

  Fid_t fids[2];
  FCB* fcbs[2];

  if (!FCB_reserve(2, fids, fcbs))
    return -1;

  pipe_cb* pcb = pipe_init(fcbs[0], fcbs[1]);

  fcbs[0]->streamobj = pcb;
  fcbs[0]->streamfunc = &reader_file_ops;

  fcbs[1]->streamobj = pcb;
  fcbs[1]->streamfunc = &writer_file_ops;

  pipe->read = fids[0];
  pipe->write = fids[1];

  return 0;
}
