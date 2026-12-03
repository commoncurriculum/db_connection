defmodule TestPoolMetrics do
  import TestHelpers

  use ExUnit.Case, async: true

  alias TestPool, as: P
  alias TestAgent, as: A
  alias TestQuery, as: Q
  alias TestResult, as: R

  test "considers checkin/checkout in metrics when ready" do
    stack = [
      {:ok, :state},
      fn _, _, _, _ ->
        receive do
          :continue -> {:ok, %Q{}, %R{}, :state}
        end
      end
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self())

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool)
    end)

    query =
      spawn_link(fn ->
        Process.put(:agent, agent)
        assert P.execute(pool, %Q{}, [:client])
      end)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)

    send(query, :continue)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool)
    end)

    assert [
             connect: [_],
             handle_execute: [%Q{}, [:client], _, :state]
           ] = A.record(agent)
  end

  test "considers idle connections on idle timeout in metrics" do
    stack = List.duplicate({:ok, :state}, 20)

    idle_interval = 100

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self(), idle_interval: idle_interval)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool)
    end)

    :timer.sleep(idle_interval)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool)
    end)

    poll(fn ->
      assert [{:connect, [_]}, {:ping, [:state]} | _] = A.record(agent)
    end)
  end

  test "considers enqueue/dequeue in metrics when busy" do
    stack = [
      {:ok, :state},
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
      end,
      fn _, _, _, _ ->
        receive do
          :continue -> {:ok, %Q{}, %R{}, :state}
        end
      end
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self(), pool_size: 2)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 2}] =
               DBConnection.get_connection_metrics(pool)
    end)

    run_query = fn ->
      spawn_link(fn ->
        Process.put(:agent, agent)
        assert P.execute(pool, %Q{}, [:client])
      end)
    end

    queries = [run_query.()]

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool)
    end)

    queries = [run_query.() | queries]

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)

    queries = [run_query.() | queries]

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 1, ready_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)

    [query3, query2, query1] = queries
    send(query1, :continue)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)

    send(query2, :continue)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool)
    end)

    send(query3, :continue)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, checkout_queue_length: 0, ready_conn_count: 2}] =
               DBConnection.get_connection_metrics(pool)
    end)

    assert [
             connect: [_],
             connect: [_],
             handle_execute: [%Q{}, [:client], _, :state],
             handle_execute: [%Q{}, [:client], _, :state],
             handle_execute: [%Q{}, [:client], _, :state]
           ] = A.record(agent)
  end

  test "counts checked out connections until they are checked in" do
    stack = [
      {:ok, :state},
      fn _, _, _, _ ->
        receive do
          :continue -> {:ok, %Q{}, %R{}, :state}
        end
      end
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self())

    poll(fn ->
      assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)

    query =
      spawn_link(fn ->
        Process.put(:agent, agent)
        assert P.execute(pool, %Q{}, [:client])
      end)

    poll(fn ->
      assert [%{ready_conn_count: 0, checked_out_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool)
    end)

    send(query, :continue)

    poll(fn ->
      assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)
  end

  test "counts only the connections checked out of itself" do
    parent = self()

    hold = fn _, _, _, _ ->
      send(parent, :executing)

      receive do
        :continue -> {:ok, %Q{}, %R{}, :state}
      end
    end

    {:ok, agent} =
      A.start_link([{:ok, :state}, {:ok, :state}, hold] ++ List.duplicate({:ok, :state}, 20))

    {:ok, busy_pool} = P.start_link(agent: agent, parent: self())
    {:ok, idle_pool} = P.start_link(agent: agent, parent: self())

    poll(fn ->
      assert [%{ready_conn_count: 1}] = DBConnection.get_connection_metrics(busy_pool)
      assert [%{ready_conn_count: 1}] = DBConnection.get_connection_metrics(idle_pool)
    end)

    query =
      spawn_link(fn ->
        Process.put(:agent, agent)
        assert P.execute(busy_pool, %Q{}, [:client])
      end)

    assert_receive :executing

    assert [%{ready_conn_count: 0, checked_out_conn_count: 1}] =
             DBConnection.get_connection_metrics(busy_pool)

    assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
             DBConnection.get_connection_metrics(idle_pool)

    send(query, :continue)
  end

  test "does not count a disconnected connection as checked out" do
    err = RuntimeError.exception("oops")
    parent = self()

    stack = [
      {:ok, :state},
      {:disconnect, err, :discon},
      :ok,
      fn _opts ->
        send(parent, {:reconnecting, self()})

        receive do
          :connect -> {:ok, :reconnected}
        end
      end
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self(), backoff_min: 10)

    assert {:error, ^err} = P.execute(pool, %Q{}, [:client])
    assert_receive {:reconnecting, conn}

    assert [%{ready_conn_count: 0, checked_out_conn_count: 0}] =
             DBConnection.get_connection_metrics(pool)

    send(conn, :connect)

    poll(fn ->
      assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)
  end

  test "stops counting a connection whose client exits while holding it" do
    parent = self()

    stack = [
      {:ok, :state},
      fn _, _, _, _ ->
        send(parent, :executing)
        Process.sleep(:infinity)
      end,
      :ok,
      {:ok, :reconnected}
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self(), backoff_min: 10)

    query =
      spawn(fn ->
        Process.put(:agent, agent)
        P.execute(pool, %Q{}, [:client])
      end)

    assert_receive :executing

    assert [%{checked_out_conn_count: 1}] = DBConnection.get_connection_metrics(pool)

    Process.exit(query, :kill)

    poll(fn ->
      assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)
  end

  test "stops counting a connection whose checkout times out" do
    parent = self()

    stack = [
      {:ok, :state},
      fn _, _, _, _ ->
        send(parent, :executing)

        receive do
          :continue -> {:ok, %Q{}, %R{}, :state}
        end
      end,
      :ok,
      {:ok, :reconnected}
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self(), backoff_min: 10)

    query =
      spawn_link(fn ->
        Process.put(:agent, agent)
        P.execute(pool, %Q{}, [:client], timeout: 50)
        send(parent, :done)
      end)

    assert_receive :executing

    poll(fn ->
      assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)

    send(query, :continue)
    assert_receive :done
  end

  test "does not count a connection whose process exited while it was checked out" do
    parent = self()

    connect = fn _opts ->
      send(parent, {:connected, self()})
      {:ok, :state}
    end

    stack = [
      connect,
      fn _, _, _, _ ->
        send(parent, :executing)

        receive do
          :continue -> {:ok, %Q{}, %R{}, :state}
        end
      end,
      connect
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self())
    assert_receive {:connected, conn}

    query =
      spawn_link(fn ->
        Process.put(:agent, agent)
        assert P.execute(pool, %Q{}, [:client])
        send(parent, :done)
      end)

    assert_receive :executing
    Process.exit(conn, :kill)
    assert_receive {:connected, _}

    poll(fn ->
      assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)

    send(query, :continue)
    assert_receive :done

    assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
             DBConnection.get_connection_metrics(pool)
  end

  test "does not count an idle connection whose process exited" do
    parent = self()

    connect = fn _opts ->
      send(parent, {:connected, self()})
      {:ok, :state}
    end

    {:ok, agent} = A.start_link([connect, connect])
    {:ok, pool} = P.start_link(agent: agent, parent: self())
    assert_receive {:connected, conn}

    poll(fn ->
      assert [%{ready_conn_count: 1}] = DBConnection.get_connection_metrics(pool)
    end)

    Process.exit(conn, :kill)
    assert_receive {:connected, _}

    poll(fn ->
      assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)
  end

  test "counts a connection the pool is pinging as ready" do
    parent = self()

    connect = fn _opts ->
      send(parent, {:connected, self()})
      {:ok, :state}
    end

    hold = fn _, _, _, _ ->
      send(parent, :executing)

      receive do
        :continue -> {:ok, %Q{}, %R{}, :state}
      end
    end

    ping = fn _state ->
      send(parent, {:pinging, self()})

      receive do
        :pong -> {:ok, :state}
      end
    end

    stack = [connect, connect, hold, ping] ++ List.duplicate({:ok, :state}, 20)
    {:ok, agent} = A.start_link(stack)

    {:ok, pool} =
      P.start_link(agent: agent, parent: self(), pool_size: 2, idle_interval: 100)

    assert_receive {:connected, _}
    assert_receive {:connected, _}

    query =
      spawn_link(fn ->
        Process.put(:agent, agent)
        assert P.execute(pool, %Q{}, [:client])
        send(parent, :done)
      end)

    assert_receive :executing
    assert_receive {:pinging, conn}

    assert [%{ready_conn_count: 1, checked_out_conn_count: 1}] =
             DBConnection.get_connection_metrics(pool)

    send(conn, :pong)

    poll(fn ->
      assert [%{ready_conn_count: 1, checked_out_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool)
    end)

    send(query, :continue)
    assert_receive :done

    poll(fn ->
      assert [%{ready_conn_count: 2, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)
  end

  test "every read counts each connection once while the pool pings them" do
    parent = self()
    pool_size = 8

    ping = fn _state ->
      send(parent, :pinged)
      Process.sleep(2)
      {:ok, :state}
    end

    stack = List.duplicate({:ok, :state}, pool_size) ++ List.duplicate(ping, 5_000)
    {:ok, agent} = A.start_link(stack)

    {:ok, pool} =
      P.start_link(agent: agent, parent: self(), pool_size: pool_size, idle_interval: 5)

    poll(fn ->
      assert [%{ready_conn_count: ^pool_size}] = DBConnection.get_connection_metrics(pool)
    end)

    reads =
      Stream.repeatedly(fn ->
        [%{ready_conn_count: ready, checked_out_conn_count: checked_out}] =
          DBConnection.get_connection_metrics(pool)

        {ready, checked_out}
      end)
      |> Stream.transform(0, fn
        _read, pings when pings >= 200 ->
          {:halt, pings}

        read, pings ->
          receive do
            :pinged -> {[read], pings + 1}
          after
            0 -> {[read], pings}
          end
      end)
      |> Enum.to_list()

    assert Enum.uniq(reads) == [{pool_size, 0}]
  end

  test "does not count a connection whose ping disconnected it while it reconnects" do
    err = RuntimeError.exception("oops")
    parent = self()

    stack = [
      {:ok, :state},
      {:disconnect, err, :discon},
      :ok,
      fn _opts ->
        send(parent, {:reconnecting, self()})

        receive do
          :connect -> {:ok, :reconnected}
        end
      end
    ]

    {:ok, agent} = A.start_link(stack ++ List.duplicate({:ok, :reconnected}, 20))
    {:ok, pool} = P.start_link(agent: agent, parent: self(), idle_interval: 50)

    assert_receive {:reconnecting, conn}

    assert [%{ready_conn_count: 0, checked_out_conn_count: 0}] =
             DBConnection.get_connection_metrics(pool)

    send(conn, :connect)

    poll(fn ->
      assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool)
    end)

    assert [{:connect, _}, {:ping, [:state]}, {:disconnect, [^err, :discon]}, {:connect, _} | _] =
             A.record(agent)
  end

  test "counts a connection checked out in a transaction that failed as checked out" do
    parent = self()

    stack = [
      {:ok, :state},
      {:ok, :began, :state},
      {:ok, :rolledback, :state}
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self())

    client =
      spawn_link(fn ->
        Process.put(:agent, agent)

        P.transaction(pool, fn conn ->
          assert {:error, :oops} = P.transaction(conn, &P.rollback(&1, :oops))
          send(parent, :holding)

          receive do
            :continue -> :ok
          end
        end)

        send(parent, :done)
      end)

    assert_receive :holding

    assert [%{ready_conn_count: 0, checked_out_conn_count: 1}] =
             DBConnection.get_connection_metrics(pool)

    send(client, :continue)
    assert_receive :done
  end

  test "counts a connection given back to the pool as ready before the pool takes it in" do
    parent = self()

    stack = [
      {:ok, :state},
      fn _, _, _, _ ->
        send(parent, :executing)

        receive do
          :continue -> {:ok, %Q{}, %R{}, :state}
        end
      end
    ]

    {:ok, agent} = A.start_link(stack)

    {:ok, pool} =
      P.start_link(
        agent: agent,
        parent: self(),
        idle_interval: 60_000,
        queue_interval: 60_000
      )

    query =
      spawn_link(fn ->
        Process.put(:agent, agent)
        assert P.execute(pool, %Q{}, [:client])
        send(parent, :done)
      end)

    assert_receive :executing
    :ok = :sys.suspend(pool)
    read = Task.async(fn -> DBConnection.get_connection_metrics(pool) end)

    poll(fn ->
      assert {:messages, [{:"$gen_call", _, :get_connection_metrics}]} =
               Process.info(pool, :messages)
    end)

    send(query, :continue)
    assert_receive :done

    assert {:messages, [{:"$gen_call", _, _}, {:"ETS-TRANSFER", _, _, {:checkin, _, _}}]} =
             Process.info(pool, :messages)

    :ok = :sys.resume(pool)

    assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] = Task.await(read)

    assert [%{ready_conn_count: 1, checked_out_conn_count: 0}] =
             DBConnection.get_connection_metrics(pool)
  end

  test "the pool reports itself once, with DBConnection.ConnectionPool to read it" do
    test = self()
    label = {:connection_pool_init, make_ref()}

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
    {:ok, pool} = P.start_link(agent: agent, parent: self(), label: label)

    assert_receive {:pool_init, %{pool_size: 1},
                    %{
                      pool: ^pool,
                      pool_module: DBConnection.ConnectionPool,
                      label: ^label,
                      connection_module: TestConnection
                    }}

    refute_received {:pool_init, _, _}

    poll(fn ->
      assert [%{source: {:pool, ^pool}, ready_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool, pool: DBConnection.ConnectionPool)
    end)
  end

  test "a read naming DBConnection.Ownership as the pool reads the connection pool" do
    stack = [
      {:ok, :state},
      fn _, _, _, _ ->
        receive do
          :continue -> {:ok, %Q{}, %R{}, :state}
        end
      end
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self())
    ref = Process.monitor(pool)

    query =
      spawn_link(fn ->
        Process.put(:agent, agent)
        assert {:ok, %Q{}, %R{}} = P.execute(pool, %Q{}, [:client])
      end)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, ready_conn_count: 0, checked_out_conn_count: 1}] =
               DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
    end)

    send(query, :continue)

    poll(fn ->
      assert [%{source: {:pool, ^pool}, ready_conn_count: 1, checked_out_conn_count: 0}] =
               DBConnection.get_connection_metrics(pool, pool: DBConnection.Ownership)
    end)

    refute_received {:DOWN, ^ref, _, _, _}
  end
end
