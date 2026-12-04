@testsetup module URLServer
    using HTTP
    using CodecZlib

    export with_url_server

    const TEXT = repeat("a,b\n1,2\n", 100_000)
    const DATA = rand(UInt8, 3 * 1024 * 1024 + 11)

    # Runs `f(base_url, hits)` with a local HTTP server. `hits` counts requests per path.
    function with_url_server(f)
        hits = Dict{String,Int}()
        lock = ReentrantLock()
        handler = function (request::HTTP.Request)
            path = HTTP.URI(request.target).path
            n = Base.@lock lock hits[path] = get(hits, path, 0) + 1
            if path == "/data.bin"
                return HTTP.Response(200, DATA)
            elseif path == "/file.csv.gz"
                return HTTP.Response(200, transcode(GzipCompressor, Vector{UInt8}(TEXT)))
            elseif path == "/flaky"
                return n < 3 ? HTTP.Response(503, "unavailable") : HTTP.Response(200, "finally")
            else
                return HTTP.Response(404, "not found")
            end
        end
        server = HTTP.serve!(handler, "127.0.0.1", 0; listenany=true, verbose=false)
        try
            f("http://127.0.0.1:$(HTTP.port(server))", hits)
        finally
            close(server)
        end
    end
end

@testitem "get_url_stream reads the body" setup=[InitializeObjectStore, URLServer] begin
    with_url_server() do base, hits
        stream = get_url_stream("$base/data.bin")
        @test read(stream) == URLServer.DATA
        @test eof(stream)
        @test hits["/data.bin"] == 1

        # Closing before the end frees the stream.
        stream = get_url_stream("$base/data.bin")
        @test read(stream, 10) == URLServer.DATA[1:10]
        close(stream)
    end
end

@testitem "get_url_stream decompresses on request" setup=[InitializeObjectStore, URLServer] begin
    using CodecZlib
    with_url_server() do base, _
        raw = read(get_url_stream("$base/file.csv.gz"))
        @test String(transcode(GzipDecompressor, raw)) == URLServer.TEXT
        @test String(read(get_url_stream("$base/file.csv.gz"; decompress="gzip"))) == URLServer.TEXT
    end
end

@testitem "get_url_stream errors" setup=[InitializeObjectStore, URLServer] begin
    with_url_server() do base, hits
        err = try
            get_url_stream("$base/missing.csv?sig=secret")
            nothing
        catch e
            e
        end
        @test err isa RustyObjectStore.GetException
        @test status_code(err) == 404
        @test occursin("/missing.csv", err.msg)
        @test !occursin("secret", err.msg)
        @test hits["/missing.csv"] == 1  # client errors are not retried

        err = try get_url_stream("s3://bucket/key"); nothing catch e; e end
        @test err isa RustyObjectStore.GetException
        @test is_parse_url(err)

        @test_throws ArgumentError get_url_stream("$base/data.bin"; opts=ClientOptions(connect_timeout_secs=1))
    end
end

@testitem "get_url_stream retries server errors" setup=[InitializeObjectStore, URLServer] begin
    with_url_server() do base, hits
        opts = ClientOptions(max_retries=3, initial_backoff_ms=1, max_backoff_ms=10)
        @test String(read(get_url_stream("$base/flaky"; opts))) == "finally"
        @test hits["/flaky"] == 3
    end
    with_url_server() do base, hits
        err = try
            get_url_stream("$base/flaky"; opts=ClientOptions(max_retries=0))
            nothing
        catch e
            e
        end
        @test status_code(err) == 503
        @test hits["/flaky"] == 1
    end
end

@testitem "reqwest status errors map to status codes" begin
    reason = RustyObjectStore.rust_message_to_reason
    @test reason("HTTP status client error (404 Not Found) for url (https://h/p)") == RustyObjectStore.StatusError(404)
    @test reason("HTTP status server error (503 Service Unavailable) for url (https://h/p)") == RustyObjectStore.StatusError(503)
    @test reason("unsupported url scheme `s3`, expected http or https") == RustyObjectStore.ParseURLError()
end
