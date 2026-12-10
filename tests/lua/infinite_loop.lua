return {
    on_request = function(req)
        if req.path == "/hang" then
            while true do end
        end
        return "allow"
    end
}
