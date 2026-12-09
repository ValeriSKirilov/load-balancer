#pragma once

#include <string>

#include "lb/backend_server.hpp"
#include "lb/lua_engine.hpp"

bool forward_to_backend(int client_fd, const std::string& request,
                        BackendServer& server, int backend_idx = -1,
                        const LuaRequest* lua_req = nullptr);