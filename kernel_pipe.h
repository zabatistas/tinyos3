#ifndef __KERNEL_PIPE_H
#define __KERNEL_PIPE_H

#include "tinyos.h"
#include "kernel_streams.h"

/**
  @file kernel_pipe.h
  @brief Pipe control block and internal pipe operations.
 */

/** @brief Bounded circular buffer size for pipes (between 4 KB and 16 KB). */
#define PIPE_BUFFER_SIZE 8192

/**
  @brief Pipe Control Block.

  Holds the bounded circular buffer and synchronization primitives shared
  between the read and write ends of a pipe (and reused by connected sockets).
 */
typedef struct pipe_control_block {
  FCB *reader;                  /**< @brief FCB of the read end, or NULL if closed */
  FCB *writer;                  /**< @brief FCB of the write end, or NULL if closed */

  CondVar has_space;            /**< @brief Signalled when space becomes available for writing */
  CondVar has_data;             /**< @brief Signalled when data becomes available for reading */

  int w_position;               /**< @brief Next write index in BUFFER */
  int r_position;               /**< @brief Next read index in BUFFER */
  int size;                     /**< @brief Number of buffered bytes currently in BUFFER */

  uint refcount;                /**< @brief Reference count (open ends + active I/O ops) */

  char BUFFER[PIPE_BUFFER_SIZE]; /**< @brief Circular byte buffer */
} pipe_cb;

/**
  @brief Allocate and initialize a new pipe control block.

  @param reader FCB of the read end
  @param writer FCB of the write end
  @returns pointer to the newly allocated pipe_cb
 */
pipe_cb* pipe_init(FCB* reader, FCB* writer);

/**
  @brief Write up to n bytes into a pipe.
 */
int pipe_write(void* pipecb_t, const char* buf, unsigned int n);

/**
  @brief Read up to n bytes from a pipe.
 */
int pipe_read(void* pipecb_t, char* buf, unsigned int n);

/**
  @brief Close the write end of a pipe.
 */
int pipe_writer_close(void* _pipecb);

/**
  @brief Close the read end of a pipe.
 */
int pipe_reader_close(void* _pipecb);

#endif
