return {
    on_request = function(req)
        if req.path == "/escape-os" then
            os.execute("id")
        elseif req.path == "/escape-io" then
            io.open("/etc/passwd", "r")
        elseif req.path == "/escape-load" then
            loadfile("/etc/passwd")
        end
        return "allow"
    end
}
