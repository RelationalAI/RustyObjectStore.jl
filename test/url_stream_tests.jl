@testsetup module URLServer
    using HTTP
    using CodecZlib

    export with_url_server

    const TEXT = repeat("a,b\n1,2\n", 100_000)
    const DATA = rand(UInt8, 3 * 1024 * 1024 + 11)

    # Runs `f(base_url, hits)` with a local HTTP server. `hits` counts requests per path.
    function with_url_server(f)
        hits = Dict{String,Int}()
        handler = function (request::HTTP.Request)
            path = HTTP.URI(request.target).path
            n = hits[path] = get(hits, path, 0) + 1
            path == "/data.bin" && return HTTP.Response(200, DATA)
            path == "/file.csv.gz" && return HTTP.Response(200, transcode(GzipCompressor, TEXT))
            path == "/flaky" && return HTTP.Response(n < 3 ? 503 : 200, "body")
            return HTTP.Response(404, "not found")
        end
        server = HTTP.serve!(handler, "127.0.0.1", 0; listenany=true, verbose=false)
        try
            f("http://127.0.0.1:$(HTTP.port(server))", hits)
        finally
            close(server)
        end
    end
end

@testitem "get_url_stream" setup=[InitializeObjectStore, URLServer] begin
    with_url_server() do base, hits
        @test read(get_url_stream("$base/data.bin")) == URLServer.DATA
        @test String(read(get_url_stream("$base/file.csv.gz"; decompress="gzip"))) == URLServer.TEXT

        # Server errors are retried, client errors are not.
        opts = ClientOptions(max_retries=3, initial_backoff_ms=1, max_backoff_ms=10)
        @test String(read(get_url_stream("$base/flaky"; opts))) == "body"
        @test hits["/flaky"] == 3

        err = try get_url_stream("$base/missing.csv?sig=secret"); catch e; e end
        @test status_code(err) == 404
        @test !occursin("secret", err.msg)
        @test hits["/missing.csv"] == 1

        err = try get_url_stream("s3://bucket/key"); catch e; e end
        @test is_parse_url(err)

        # Only retry settings are supported.
        @test_throws RustyObjectStore.GetException get_url_stream("$base/data.bin"; opts=ClientOptions(connect_timeout_secs=1))
    end
end
