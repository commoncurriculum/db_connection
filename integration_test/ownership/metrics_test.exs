defmodule TestOwnershipMetrics do
  import TestHelpers

  use ExUnit.Case, async: true

  alias TestPool, as: P
  alias TestAgent, as: A
  alias TestQuery, as: Q
  alias TestResult, as: R

  test "starts without proxy processes" do
    stack = [
      {:ok, :state}
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self())

    poll(fn ->
      assert [%{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
    end)

    assert [
             connect: [_]
           ] = A.record(agent)
  end

  test "counts a connection the pool is pinging as ready in the pool's row" do
    parent = self()

    ping = fn _state ->
      send(parent, {:pinging, self()})

      receive do
        :pong -> {:ok, :state}
      end
    end

    {:ok, agent} = A.start_link([{:ok, :state}, ping] ++ List.duplicate({:ok, :state}, 20))
    {:ok, pool} = P.start_link(agent: agent, parent: self(), idle_interval: 50)

    assert_receive {:pinging, conn}

    assert [%{source: {:pool, _}, ready_conn_count: 1, checked_out_conn_count: 0}] =
             DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)

    send(conn, :pong)

    poll(fn ->
      assert [%{source: {:pool, _}, ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
    end)
  end

  test "a proxy whose client disconnected the connection holds no connection" do
    err = RuntimeError.exception("oops")

    stack = [
      {:ok, :state},
      {:disconnect, err, :discon},
      :ok,
      {:ok, :reconnected}
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self(), ownership_mode: :manual)
    assert :ok = DBConnection.Ownership.ownership_checkout(pool, [])
    assert {:error, ^err} = P.execute(pool, %Q{}, [:client], pool: DBConnection.Ownership)

    poll(fn ->
      assert [
               %{source: {:pool, _}, ready_conn_count: 1, checked_out_conn_count: 0},
               %{source: {:proxy, _}, ready_conn_count: 0, checked_out_conn_count: 0}
             ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
    end)
  end

  test "a proxy does not count a connection whose process exited" do
    parent = self()

    connect = fn _opts ->
      send(parent, {:connected, self()})
      {:ok, :state}
    end

    {:ok, agent} = A.start_link([connect, connect])
    {:ok, pool} = P.start_link(agent: agent, parent: self(), ownership_mode: :manual)
    assert_receive {:connected, conn}
    assert :ok = DBConnection.Ownership.ownership_checkout(pool, [])

    assert [
             %{source: {:pool, _}, ready_conn_count: 0, checked_out_conn_count: 0},
             %{source: {:proxy, _}, ready_conn_count: 1, checked_out_conn_count: 0}
           ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)

    Process.exit(conn, :kill)
    assert_receive {:connected, _}

    poll(fn ->
      assert [
               %{source: {:pool, _}, ready_conn_count: 1, checked_out_conn_count: 0},
               %{source: {:proxy, _}, ready_conn_count: 0, checked_out_conn_count: 0}
             ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
    end)
  end

  describe "with `:ownership_mode` = :manual" do
    setup do
      stack = [
        {:ok, :state},
        fn _, _, _, _ ->
          receive do
            :continue -> {:ok, %Q{}, %R{}, :state}
          end
        end,
        fn _, _, _, _ ->
          receive do
            :continue -> {:ok, %Q{}, %R{}, :state}
          end
        end
      ]

      {:ok, agent} = A.start_link(stack)
      {:ok, pool} = P.start_link(agent: agent, parent: self(), ownership_mode: :manual)

      {:ok, %{agent: agent, pool: pool}}
    end

    test "considers a manual checkin and checkout", %{agent: agent, pool: pool} do
      poll(fn ->
        assert [%{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}] =
                 DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert :ok = DBConnection.Ownership.ownership_checkout(pool, [])

      poll(fn ->
        assert [
                 %{
                   source: {:pool, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 0
                 },
                 %{
                   source: {:proxy, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 1,
                   checked_out_conn_count: 0
                 }
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert :ok = DBConnection.Ownership.ownership_checkin(pool, [])

      poll(fn ->
        assert [
                 %{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert [
               connect: [_]
             ] = A.record(agent)
    end

    test "considers a query in progress", %{agent: agent, pool: pool} do
      poll(fn ->
        assert [%{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}] =
                 DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert :ok = DBConnection.Ownership.ownership_checkout(pool, [])

      parent = self()

      query =
        spawn_link(fn ->
          Process.put(:agent, agent)
          assert P.execute(pool, %Q{}, [:client], caller: parent, pool: DBConnection.Ownership)
        end)

      poll(fn ->
        assert [
                 %{source: {:pool, _}, ready_conn_count: 0, checked_out_conn_count: 0},
                 %{source: {:proxy, _}, ready_conn_count: 0, checked_out_conn_count: 1}
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      send(query, :continue)

      poll(fn ->
        assert [
                 %{source: {:pool, _}, ready_conn_count: 0, checked_out_conn_count: 0},
                 %{source: {:proxy, _}, ready_conn_count: 1, checked_out_conn_count: 0}
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert :ok = DBConnection.Ownership.ownership_checkin(pool, [])

      poll(fn ->
        assert [
                 %{source: {:pool, _}, ready_conn_count: 1, checked_out_conn_count: 0}
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert [
               connect: [_],
               handle_execute: [%Q{}, [:client], _, :state]
             ] = A.record(agent)
    end
  end

  describe "with `:ownership_mode = :auto`" do
    setup do
      stack = [
        {:ok, :state},
        fn _, _, _, _ ->
          receive do
            :continue -> {:ok, %Q{}, %R{}, :state}
          end
        end,
        fn _, _, _, _ ->
          receive do
            :continue -> {:ok, %Q{}, %R{}, :state}
          end
        end
      ]

      {:ok, agent} = A.start_link(stack)
      {:ok, pool} = P.start_link(agent: agent, parent: self(), ownership_mode: :auto, name: :auto)

      {:ok, %{agent: agent, pool: pool}}
    end

    test "implicitly checkouts and considers a manual checkin", %{
      pool: pool,
      agent: agent
    } do
      poll(fn ->
        assert [%{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}] =
                 DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      query =
        spawn_link(fn ->
          Process.put(:agent, agent)
          assert P.execute(pool, %Q{}, [:client], pool: DBConnection.Ownership)
          DBConnection.Ownership.ownership_checkin(pool, [])
        end)

      poll(fn ->
        assert [
                 %{
                   source: {:pool, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 0
                 },
                 %{
                   source: {:proxy, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 1
                 }
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      send(query, :continue)

      poll(fn ->
        assert [
                 %{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert [
               connect: [_],
               handle_execute: [%Q{}, [:client], _, :state]
             ] = A.record(agent)
    end

    test "implicitly checkouts and checkins in case the proxy dies", %{
      pool: pool,
      agent: agent
    } do
      poll(fn ->
        assert [%{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}] =
                 DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      query =
        spawn_link(fn ->
          Process.put(:agent, agent)
          assert P.execute(pool, %Q{}, [:client], pool: DBConnection.Ownership)
        end)

      poll(fn ->
        assert [
                 %{
                   source: {:pool, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 0
                 },
                 %{
                   source: {:proxy, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 1
                 }
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      send(query, :continue)

      poll(fn ->
        assert [
                 %{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert [
               connect: [_],
               handle_execute: [%Q{}, [:client], _, :state]
             ] = A.record(agent)
    end

    test "implicitly checkouts and enqueues in case the proxy is busy", %{
      pool: pool,
      agent: agent
    } do
      poll(fn ->
        assert [%{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}] =
                 DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      parent = self()

      query_fn = fn ->
        Process.put(:agent, agent)

        assert P.execute(pool, %Q{}, [:client],
                 name: :auto,
                 caller: parent,
                 pool: DBConnection.Ownership
               )
      end

      query1 = spawn_link(query_fn)

      poll(fn ->
        assert [
                 %{
                   source: {:pool, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 0
                 },
                 %{
                   source: {:proxy, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 1
                 }
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      query2 = spawn_link(query_fn)

      poll(fn ->
        assert [
                 %{
                   source: {:pool, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 0
                 },
                 %{
                   source: {:proxy, _},
                   checkout_queue_length: 1,
                   ready_conn_count: 0,
                   checked_out_conn_count: 1
                 }
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      send(query1, :continue)

      poll(fn ->
        assert [
                 %{
                   source: {:pool, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 0
                 },
                 %{
                   source: {:proxy, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 1
                 }
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      send(query2, :continue)

      poll(fn ->
        assert [
                 %{
                   source: {:pool, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 0,
                   checked_out_conn_count: 0
                 },
                 %{
                   source: {:proxy, _},
                   checkout_queue_length: 0,
                   ready_conn_count: 1,
                   checked_out_conn_count: 0
                 }
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert :ok = DBConnection.Ownership.ownership_checkin(pool, [])

      poll(fn ->
        assert [
                 %{source: {:pool, _}, checkout_queue_length: 0, ready_conn_count: 1}
               ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
      end)

      assert [
               connect: [_],
               handle_execute: [%Q{}, [:client], _, :state],
               handle_execute: [%Q{}, [:client], _, :state]
             ] = A.record(agent)
    end
  end

  test "reading the metrics never waits on a proxy checking out from a busy pool" do
    stack = [
      {:ok, :state},
      fn _, _, _, _ ->
        receive do
          :continue -> {:ok, %Q{}, %R{}, :state}
        end
      end
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self(), ownership_mode: :manual)
    assert :ok = DBConnection.Ownership.ownership_checkout(pool, [])
    owner = self()

    query =
      spawn_link(fn ->
        Process.put(:agent, agent)
        P.execute(pool, %Q{}, [:client], caller: owner, pool: DBConnection.Ownership)
      end)

    poll(fn ->
      assert [_, %{source: {:proxy, _}, checked_out_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
    end)

    waiting_owners =
      for _ <- 1..2 do
        spawn(fn -> DBConnection.Ownership.ownership_checkout(pool, timeout: :infinity) end)
      end

    checking_out? = fn proxy ->
      {:current_stacktrace, stack} = Process.info(proxy, :current_stacktrace)
      Enum.any?(stack, &match?({DBConnection.Holder, :checkout, _, _}, &1))
    end

    poll(fn ->
      proxies =
        for owner <- waiting_owners,
            {:owner, _, proxy} <- [Map.get(:sys.get_state(pool).checkouts, owner)],
            do: proxy

      assert [_, _] = proxies
      assert Enum.all?(proxies, checking_out?)
    end)

    read = Task.async(fn -> P.get_connection_metrics(pool, pool: DBConnection.Ownership) end)

    assert {:ok, rows} = Task.yield(read, 1_000)

    assert [%{source: {:pool, _}} = pool_row | proxy_rows] = rows
    assert %{ready_conn_count: 0, checked_out_conn_count: 0, checkout_queue_length: 2} = pool_row
    assert length(proxy_rows) == 3

    assert %{ready_conn_count: 0, checked_out_conn_count: 1, checkout_queue_length: 0} =
             Enum.reduce(proxy_rows, fn row, acc ->
               Map.merge(acc, row, fn
                 :source, _, _ -> nil
                 _, a, b -> a + b
               end)
             end)

    assert :ok =
             DBConnection.Ownership.ownership_allow(pool, owner, spawn(fn -> :ok end),
               timeout: 1_000
             )

    send(query, :continue)
  end

  test "a read never counts more connections than the pool has while owners come and go" do
    pool_size = 4
    workers = 20
    queries = 25

    execute = fn _, _, _, _ ->
      Process.sleep(1)
      {:ok, %Q{}, %R{}, :state}
    end

    stack =
      List.duplicate({:ok, :state}, pool_size) ++ List.duplicate(execute, workers * queries)

    {:ok, agent} = A.start_link(stack)

    {:ok, pool} =
      P.start_link(
        agent: agent,
        parent: self(),
        ownership_mode: :auto,
        pool_size: pool_size,
        idle_interval: 60_000,
        queue_target: 5_000,
        queue_interval: 5_000
      )

    poll(fn ->
      assert [%{ready_conn_count: ^pool_size}] =
               DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
    end)

    tasks =
      for _ <- 1..workers do
        Task.async(fn ->
          Process.put(:agent, agent)

          for _ <- 1..queries do
            assert {:ok, %Q{}, %R{}} =
                     P.execute(pool, %Q{}, [:client], pool: DBConnection.Ownership)

            assert :ok = DBConnection.Ownership.ownership_checkin(pool, [])
          end
        end)
      end

    counts =
      Stream.repeatedly(fn ->
        pool
        |> DBConnection.get_connection_metrics(pool: DBConnection.Ownership)
        |> Enum.map(&(&1.ready_conn_count + &1.checked_out_conn_count))
        |> Enum.sum()
      end)
      |> Enum.take_while(fn _ -> Enum.any?(tasks, &Process.alive?(&1.pid)) end)

    Task.await_many(tasks, 30_000)
    assert length(counts) > 10
    assert Enum.max(counts) <= pool_size
  end

  test "the ownership manager reports the pool once, with DBConnection.Ownership to read it" do
    test = self()
    label = {:ownership_pool_init, make_ref()}

    :telemetry.attach(
      label,
      [:db_connection, :pool, :init],
      fn _, measurements, metadata, _ ->
        if metadata.label == label, do: send(test, {:pool_init, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(label) end)

    {:ok, agent} = A.start_link([{:ok, :state}])

    {:ok, pool} =
      P.start_link(agent: agent, parent: self(), label: label, ownership_mode: :manual)

    assert_receive {:pool_init, %{pool_size: 1},
                    %{
                      pool: ^pool,
                      pool_module: DBConnection.Ownership,
                      label: ^label,
                      connection_module: TestConnection
                    }}

    refute_received {:pool_init, _, _}
    assert :ok = DBConnection.Ownership.ownership_checkout(pool, [])

    poll(fn ->
      assert [
               %{source: {:pool, _}, ready_conn_count: 0, checked_out_conn_count: 0},
               %{source: {:proxy, _}, ready_conn_count: 1, checked_out_conn_count: 0}
             ] = DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
    end)
  end

  test "a read that names no pool reads the ownership manager" do
    {:ok, agent} = A.start_link([{:ok, :state}, {:ok, %Q{}, %R{}, :state}])
    {:ok, pool} = P.start_link(agent: agent, parent: self(), ownership_mode: :manual)
    ref = Process.monitor(pool)
    assert :ok = DBConnection.Ownership.ownership_checkout(pool, [])

    poll(fn ->
      assert [
               %{source: {:pool, _}, ready_conn_count: 0, checked_out_conn_count: 0},
               %{source: {:proxy, _}, ready_conn_count: 1, checked_out_conn_count: 0}
             ] = DBConnection.get_connection_metrics(pool)
    end)

    assert {:ok, %Q{}, %R{}} = P.execute(pool, %Q{}, [:client], pool: DBConnection.Ownership)
    refute_received {:DOWN, ^ref, _, _, _}
  end
end
