#ifndef __KERNEL_SOCKET_H
#define __KERNEL_SOCKET_H

#include "tinyos.h"
#include "kernel_streams.h"
#include "kernel_pipe.h"

/**
  @file kernel_socket.h
  @brief Local socket control blocks and initialization API.
 */

/** @brief Lifecycle state of a socket. */
typedef enum socket_type_e {
  SOCKET_LISTENER, /**< @brief Listening socket accepting incoming connections */
  SOCKET_UNBOUND,  /**< @brief Newly created, unconnected, non-listening socket */
  SOCKET_PEER      /**< @brief Connected socket backed by two opposing pipes */
} socket_type;

typedef struct socket_control_block socket_cb;

/** @brief Data specific to a listening socket. */
typedef struct listener_socket {
  rlnode queue;          /**< @brief Queue of pending connection_request nodes */
  CondVar req_available; /**< @brief Signalled on incoming Connect() or listener Close() */
} listener_socket;

/** @brief Data specific to a connected peer socket. */
typedef struct peer_socket {
  socket_cb* peer;       /**< @brief Connected peer socket control block */
  pipe_cb* write_pipe;   /**< @brief Pipe used for outgoing writes */
  pipe_cb* read_pipe;    /**< @brief Pipe used for incoming reads */
} peer_socket;

/** @brief Socket Control Block. */
struct socket_control_block {
  uint refcount;         /**< @brief Reference count (FCB + active Accept/Connect calls) */
  FCB* fcb;              /**< @brief Owning FCB, or NULL once closed */
  socket_type type;      /**< @brief Current socket type */
  port_t port;           /**< @brief Bound port (NOPORT or 1..MAX_PORT) */
  int connecting;        /**< @brief Non-zero while a Connect() call is in progress */

  union {
    listener_socket listener_s;
    peer_socket peer_s;
  };
};

/** @brief Pending client connection request queued on a listener socket. */
typedef struct connection_request {
  int admitted;          /**< @brief 0 = pending, 1 = admitted, -1 = rejected/closed */
  socket_cb* peer;       /**< @brief Client's socket control block */
  CondVar connected_cv;  /**< @brief Condition variable waited on by Connect() */
  rlnode queue_node;     /**< @brief Intrusive node in listener_s.queue */
} connection_request;

/**
  @brief Initialize the socket subsystem (clears PORT_MAP).

  Called during kernel startup in boot_tinyos_kernel().
 */
void initialize_sockets();

#endif
