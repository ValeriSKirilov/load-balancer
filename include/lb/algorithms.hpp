#pragma once

#include <functional>
#include <string>
#include <vector>

#include "lb/backend_server.hpp"
#include "lb/lua_engine.hpp"

using RouterFunc =
    std::function<int(const std::vector<BackendServer>&, const std::string&)>;

RouterFunc get_algorithm(const std::string& name);

bool set_active_algorithm(const std::string& name);
std::string get_active_algorithm_name();
bool is_active_algorithm_lua();
int route_with_active_algorithm(const std::vector<BackendServer>& servers,
                                const std::string& client_ip,
                                const LuaRequest* lua_req = nullptr);

void init_wrr_schedule(const std::vector<BackendServer>& servers);