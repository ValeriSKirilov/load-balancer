local function hash_string(s)
    local h = 5381
    for i = 1, #s do
        h = ((h * 33) + string.byte(s, i)) % 2147483647
    end
    return h
end

return {
    algorithms = {
        -- Deterministic: always picks the highest-index healthy backend (9003 -> 9002 -> 9001)
        PICK_LAST = function(req, backends)
            for i = #backends, 1, -1 do
                if backends[i].healthy then
                    return backends[i].id
                end
            end
            return nil
        end,

        -- Sticky routing by X-Session-Id header (proves req.headers reaches Lua algorithms)
        HEADER_STICKY = function(req, backends)
            local healthy = {}
            for _, b in ipairs(backends) do
                if b.healthy then
                    table.insert(healthy, b)
                end
            end
            if #healthy == 0 then return nil end

            local key = req.headers["x-session-id"] or req.client_ip or "default"
            local idx = (hash_string(key) % #healthy) + 1
            return healthy[idx].id
        end,

        -- Power of Two Random Choices (active connections, tie-broken by latency)
        P2C = function(req, backends)
            local healthy = {}
            for _, b in ipairs(backends) do
                if b.healthy then
                    table.insert(healthy, b)
                end
            end
            if #healthy == 0 then return nil end
            if #healthy == 1 then return healthy[1].id end

            local i = math.random(1, #healthy)
            local j = math.random(1, #healthy - 1)
            if j >= i then j = j + 1 end

            local a, b = healthy[i], healthy[j]
            if a.active_connections ~= b.active_connections then
                return (a.active_connections < b.active_connections) and a.id or b.id
            end

            local lat_a = a.avg_latency_us or a.avg_latency_ms or 1
            local lat_b = b.avg_latency_us or b.avg_latency_ms or 1
            return (lat_a <= lat_b) and a.id or b.id
        end
    }
}