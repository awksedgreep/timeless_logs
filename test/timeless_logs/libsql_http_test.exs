defmodule TimelessLogs.LibsqlHTTPTest do
  use ExUnit.Case, async: false

  @data_dir "test/tmp/libsql_http_#{System.unique_integer([:positive])}"
  @port 19_900 + rem(System.unique_integer([:positive]), 500)
  @extension System.get_env("TIMELESS_EXT_PATH") ||
               Path.expand("../../../timeless-libsql/target/release/libtimeless_ext.so", __DIR__)

  setup do
    Application.stop(:timeless_logs)
    File.rm_rf!(@data_dir)
    # Simulate a fresh VM: libSQL has no ingest-pressure gauges installed.
    :persistent_term.erase({TimelessLogs.IngestPressure, :gauges})

    previous = %{
      engine: Application.get_env(:timeless_logs, :engine),
      data_dir: Application.get_env(:timeless_logs, :data_dir),
      extension_path: Application.get_env(:timeless_logs, :extension_path),
      http: Application.get_env(:timeless_logs, :http)
    }

    Application.put_env(:timeless_logs, :engine, :libsql)
    Application.put_env(:timeless_logs, :data_dir, @data_dir)
    Application.put_env(:timeless_logs, :extension_path, @extension)
    Application.put_env(:timeless_logs, :http, port: @port)
    {:ok, _} = Application.ensure_all_started(:timeless_logs)
    Process.sleep(100)

    on_exit(fn ->
      Application.stop(:timeless_logs)

      for {key, value} <- previous do
        case value do
          nil -> Application.delete_env(:timeless_logs, key)
          _ -> Application.put_env(:timeless_logs, key, value)
        end
      end

      File.rm_rf!(@data_dir)
      {:ok, _} = Application.ensure_all_started(:timeless_logs)
    end)

    :ok
  end

  test "starts the configured HTTP server and /health works on libsql" do
    resp = TimelessLogs.TestHTTP.get(@port, "/health")

    assert resp.status == 200
    body = :json.decode(resp.body)
    assert body["status"] == "ok"
    assert body["queued_entries"] == 0
    assert body["raw_debt_bytes"] == 0
    assert is_integer(body["entries"])
    assert is_integer(body["blocks"])
    assert is_integer(body["disk_size"])
  end

  test "ingests NDJSON through the auto-started HTTP server" do
    body = ~s({"_msg":"hello from libsql http","level":"info","service":"api"})

    resp =
      TimelessLogs.TestHTTP.post(@port, "/insert/jsonline", body,
        content_type: "application/x-ndjson"
      )

    assert resp.status == 204
    assert :ok = TimelessLogs.flush()

    assert {:ok, %TimelessLogs.Result{entries: [entry]}} =
             TimelessLogs.query(message: "hello from libsql http")

    assert entry.message == "hello from libsql http"
  end
end
