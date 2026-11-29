
#include "tinyos.h"
#include "kernel_socket.h"
#include "kernel_pipe.h"
#include "kernel_cc.h"
#include "kernel_streams.h"
#include "util.h"


/* Global port map: PORT_MAP[p] points to the listener socket on port p (1..MAX_PORT) */
static socket_cb* PORT_MAP[MAX_PORT + 1];


void initialize_sockets()
{
  for (int i = 0; i <= MAX_PORT; i++) {
    PORT_MAP[i] = NULL;
  }
}


static inline void scb_incref(socket_cb* scb)
{
  scb->refcount++;
}

static inline void scb_decref(socket_cb* scb)
{
  scb->refcount--;
  if (scb->refcount == 0) {
    free(scb);
  }
}


static int socket_read(void* sockb, char* buf, unsigned int n);
static int socket_write(void* sockb, const char* buf, unsigned int n);
static int socket_close(void* sockb);

static file_ops socket_file_ops = {
  .Open = NULL,
  .Read = socket_read,
  .Write = socket_write,
  .Close = socket_close
};


static socket_cb* get_socket_cb(Fid_t sock)
{
  FCB* fcb = get_fcb(sock);
  if (fcb == NULL || fcb->streamfunc != &socket_file_ops)
    return NULL;
  return (socket_cb*)fcb->streamobj;
}


static int socket_read(void* sockb, char* buf, unsigned int n)
{
  socket_cb* scb = (socket_cb*)sockb;
  if (scb == NULL || scb->type != SOCKET_PEER || scb->peer_s.read_pipe == NULL)
    return -1;
  return pipe_read(scb->peer_s.read_pipe, buf, n);
}


static int socket_write(void* sockb, const char* buf, unsigned int n)
{
  socket_cb* scb = (socket_cb*)sockb;
  if (scb == NULL || scb->type != SOCKET_PEER || scb->peer_s.write_pipe == NULL)
    return -1;
  return pipe_write(scb->peer_s.write_pipe, buf, n);
}


static int socket_close(void* sockb)
{
  socket_cb* scb = (socket_cb*)sockb;
  if (scb == NULL)
    return -1;

  scb->fcb = NULL;

  switch (scb->type) {
    case SOCKET_LISTENER:
      if (scb->port > NOPORT && scb->port <= MAX_PORT && PORT_MAP[scb->port] == scb) {
        PORT_MAP[scb->port] = NULL;
      }
      /* Reject all queued Connect() requests so clients unblock immediately */
      while (!is_rlist_empty(&scb->listener_s.queue)) {
        rlnode* node = rlist_pop_front(&scb->listener_s.queue);
        connection_request* req = (connection_request*)node->obj;
        req->admitted = -1;
        kernel_signal(&req->connected_cv);
      }
      /* Wake up all threads blocked in Accept() */
      kernel_broadcast(&scb->listener_s.req_available);
      break;

    case SOCKET_PEER:
      if (scb->peer_s.read_pipe != NULL) {
        pipe_reader_close(scb->peer_s.read_pipe);
        scb->peer_s.read_pipe = NULL;
      }
      if (scb->peer_s.write_pipe != NULL) {
        pipe_writer_close(scb->peer_s.write_pipe);
        scb->peer_s.write_pipe = NULL;
      }
      scb->peer_s.peer = NULL;
      break;

    case SOCKET_UNBOUND:
      break;
  }

  scb_decref(scb);
  return 0;
}


Fid_t sys_Socket(port_t port)
{
  if (port < NOPORT || port > MAX_PORT)
    return NOFILE;

  Fid_t fid;
  FCB* fcb;
  if (!FCB_reserve(1, &fid, &fcb))
    return NOFILE;

  socket_cb* scb = (socket_cb*)xmalloc(sizeof(socket_cb));
  scb->refcount = 1; /* Owned by FCB */
  scb->fcb = fcb;
  scb->type = SOCKET_UNBOUND;
  scb->port = port;
  scb->connecting = 0;

  fcb->streamobj = scb;
  fcb->streamfunc = &socket_file_ops;

  return fid;
}


int sys_Listen(Fid_t sock)
{
  socket_cb* scb = get_socket_cb(sock);
  if (scb == NULL)
    return -1;
  if (scb->port <= NOPORT || scb->port > MAX_PORT)
    return -1;
  if (scb->type != SOCKET_UNBOUND || scb->connecting)
    return -1;
  if (PORT_MAP[scb->port] != NULL)
    return -1;

  scb->type = SOCKET_LISTENER;
  rlnode_init(&scb->listener_s.queue, NULL);
  scb->listener_s.req_available = COND_INIT;
  PORT_MAP[scb->port] = scb;

  return 0;
}


Fid_t sys_Accept(Fid_t lsock)
{
  socket_cb* lscb = get_socket_cb(lsock);
  if (lscb == NULL || lscb->type != SOCKET_LISTENER)
    return NOFILE;

  scb_incref(lscb);

  connection_request* req = NULL;
  while (1) {
    while (is_rlist_empty(&lscb->listener_s.queue) && lscb->fcb != NULL) {
      kernel_wait(&lscb->listener_s.req_available, SCHED_PIPE);
    }

    if (lscb->fcb == NULL) {
      scb_decref(lscb);
      return NOFILE;
    }

    rlnode* node = rlist_pop_front(&lscb->listener_s.queue);
    req = (connection_request*)node->obj;

    /* Skip request if client socket was closed while waiting */
    if (req->peer->fcb == NULL) {
      req->admitted = -1;
      kernel_signal(&req->connected_cv);
      continue;
    }

    break;
  }

  Fid_t peer2_fid = sys_Socket(NOPORT);
  if (peer2_fid == NOFILE) {
    req->admitted = -1;
    kernel_signal(&req->connected_cv);
    scb_decref(lscb);
    return NOFILE;
  }

  socket_cb* peer1 = req->peer;
  socket_cb* peer2 = get_socket_cb(peer2_fid);

  /* Two opposing pipes:
     pipe1: peer1 writes -> peer2 reads
     pipe2: peer2 writes -> peer1 reads */
  pipe_cb* pipe1 = pipe_init(peer2->fcb, peer1->fcb);
  pipe_cb* pipe2 = pipe_init(peer1->fcb, peer2->fcb);

  peer1->type = SOCKET_PEER;
  peer1->peer_s.peer = peer2;
  peer1->peer_s.write_pipe = pipe1;
  peer1->peer_s.read_pipe = pipe2;

  peer2->type = SOCKET_PEER;
  peer2->peer_s.peer = peer1;
  peer2->peer_s.write_pipe = pipe2;
  peer2->peer_s.read_pipe = pipe1;

  req->admitted = 1;
  kernel_signal(&req->connected_cv);

  scb_decref(lscb);
  return peer2_fid;
}


int sys_Connect(Fid_t sock, port_t port, timeout_t timeout)
{
  socket_cb* scb = get_socket_cb(sock);
  if (scb == NULL || scb->type != SOCKET_UNBOUND || scb->connecting)
    return -1;

  if (port <= NOPORT || port > MAX_PORT)
    return -1;

  socket_cb* lscb = PORT_MAP[port];
  if (lscb == NULL || lscb->type != SOCKET_LISTENER)
    return -1;

  scb->connecting = 1;
  scb_incref(scb);
  scb_incref(lscb);

  connection_request req;
  req.admitted = 0;
  req.peer = scb;
  req.connected_cv = COND_INIT;
  rlnode_init(&req.queue_node, &req);

  rlist_push_back(&lscb->listener_s.queue, &req.queue_node);
  kernel_signal(&lscb->listener_s.req_available);

  TimerDuration wait_dur = ((long)timeout < 0) ? NO_TIMEOUT : (TimerDuration)timeout * 1000ul;

  while (req.admitted == 0) {
    int signalled = kernel_timedwait(&req.connected_cv, SCHED_PIPE, wait_dur);
    if (!signalled)
      break;
  }

  if (req.admitted != 1) {
    /* Safe no-op if already popped by Accept() or listener Close() */
    rlist_remove(&req.queue_node);
  }

  scb->connecting = 0;
  int retval = (req.admitted == 1) ? 0 : -1;

  scb_decref(lscb);
  scb_decref(scb);

  return retval;
}


int sys_ShutDown(Fid_t sock, shutdown_mode how)
{
  socket_cb* scb = get_socket_cb(sock);
  if (scb == NULL || scb->type != SOCKET_PEER)
    return -1;

  switch (how) {
    case SHUTDOWN_READ:
      if (scb->peer_s.read_pipe != NULL) {
        pipe_reader_close(scb->peer_s.read_pipe);
        scb->peer_s.read_pipe = NULL;
      }
      return 0;

    case SHUTDOWN_WRITE:
      if (scb->peer_s.write_pipe != NULL) {
        pipe_writer_close(scb->peer_s.write_pipe);
        scb->peer_s.write_pipe = NULL;
      }
      return 0;

    case SHUTDOWN_BOTH:
      if (scb->peer_s.read_pipe != NULL) {
        pipe_reader_close(scb->peer_s.read_pipe);
        scb->peer_s.read_pipe = NULL;
      }
      if (scb->peer_s.write_pipe != NULL) {
        pipe_writer_close(scb->peer_s.write_pipe);
        scb->peer_s.write_pipe = NULL;
      }
      return 0;

    default:
      return -1;
  }
}
