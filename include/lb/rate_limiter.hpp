#pragma once

#include <string>

bool is_rate_limited(const std::string& client_ip);

int get_rate_limit();