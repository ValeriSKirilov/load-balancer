#pragma once

#include <atomic>
#include <cstddef>
#include <string>
#include <vector>

#include "lb/algorithms.hpp"
#include "lb/backend_server.hpp"

struct ClientContext {
  int client_fd;
  std::string request_buffer;
  std::string client_ip;
  long long connected_at_ms;

  std::atomic<bool> in_worker{false};
  std::atomic<bool> expired{false};
};

void register_client(ClientContext* ctx);

void destroy_client(ClientContext* ctx);

void expire_stale_clients();

void destroy_all_clients();

size_t live_client_count();

void handle_client(ClientContext* ctx, std::vector<BackendServer>& servers,
                   RouterFunc selected_router_func, int epoll_fd);