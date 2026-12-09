#include <cstdio>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

#include "lb/algorithms.hpp"
#include "lb/backend_server.hpp"
#include "lb/config_loader.hpp"
#include "lb/constants.hpp"
#include "lb/lua_engine.hpp"
#include "lb/rate_limiter.hpp"
#include "lb/server.hpp"

int main(int argc, char* argv[]) {
  if (argc > 1 &&
      (argv[1] == std::string("-help") || argv[1] == std::string("--help") ||
       argv[1] == std::string("-h"))) {
    std::cerr << USAGE;
    return 1;
  }

  std::string algorithm_str = "ROUND_ROBIN";
  int num_threads = 4;
  std::string configFile = "backend.conf";
  std::string lua_scripts;

  if (argc >= 2) {
    algorithm_str = argv[1];
  }

  if (argc >= 3) {
    try {
      int threads_count = std::stoi(argv[2]);
      if (threads_count < 1 || threads_count > 64) {
        std::fprintf(stderr, INVALID_THREAD_COUNT_ERROR, argv[2]);
        return 1;
      }
      num_threads = threads_count;
    } catch (const std::invalid_argument&) {
      std::fprintf(stderr, INVALID_THREAD_COUNT_ERROR, argv[2]);
      return 1;
    } catch (const std::out_of_range&) {
      std::fprintf(stderr, INVALID_THREAD_COUNT_ERROR, argv[2]);
      return 1;
    }
  }

  if (argc >= 4) {
    configFile = argv[3];
  }

  if (argc >= 5) {
    lua_scripts = argv[4];
  } else if (const char* env_scripts = std::getenv("LB_LUA_SCRIPTS")) {
    lua_scripts = env_scripts;
  }

  if (!lua_scripts.empty()) {
    if (!init_lua_scripts(lua_scripts)) {
      std::cerr << "[ERROR] Failed to initialize Lua scripts: '" << lua_scripts
                << "'\n";
      return 1;
    }
  }

  if (!set_active_algorithm(algorithm_str)) {
    std::fprintf(stderr, INVALID_ALG_ERROR, algorithm_str.c_str());
    const auto lua_algos = lua_get_algorithm_names();
    if (!lua_algos.empty()) {
      std::cerr << "Loaded Lua algorithms:";
      for (const auto& name : lua_algos) {
        std::cerr << " " << name;
      }
      std::cerr << "\n";
    }
    return 1;
  }

  RouterFunc router = get_algorithm(algorithm_str);
  if (!router) {
    router = get_algorithm("ROUND_ROBIN");
  }

  std::vector<BackendServer> servers = load_backend_servers(configFile);
  if (servers.empty()) {
    return 1;
  }

  init_wrr_schedule(servers);

  std::cerr << "[INFO] algorithm=" << algorithm_str
            << " threads=" << num_threads << " backends=" << servers.size()
            << " rate_limit=" << get_rate_limit() << " req/s per IP"
            << (get_rate_limit() == 0 ? " (disabled)" : "");
  if (!lua_scripts.empty()) {
    std::cerr << " lua_scripts=\"" << lua_scripts << "\""
              << " lua_hooks=[on_request="
              << (lua_has_on_request() ? "on" : "off")
              << ",on_response=" << (lua_has_on_response() ? "on" : "off")
              << ",algorithms=" << lua_get_algorithm_names().size() << "]";
  }
  std::cerr << "\n";

  return run_server(servers, router, num_threads);
}