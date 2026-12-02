defmodule TestInfo do
  use ExUnit.Case, async: true

  alias TestPool, as: P
  alias TestAgent, as: A
  alias TestQuery, as: Q
  alias TestResult, as: R

  test "a message the adapter disconnects on reconnects a connection waiting in the pool" do
    parent = self()
    err = DBConnection.ConnectionError.exception("closed")

    stack = [
      fn opts ->
        Process.put(:handle_info, true)
        send(opts[:parent], {:hi, self()})
        {:ok, :old}
      end,
      {:ok, %Q{}, %R{}, :old},
      fn :closed, :old -> {:disconnect, err} end,
      fn ^err, :old ->
        send(parent, :disconnected)
        :ok
      end,
      fn opts ->
        send(opts[:parent], {:hi, self()})
        {:ok, :new}
      end,
      {:ok, %Q{}, %R{}, :new}
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self())
    assert_receive {:hi, conn}
    assert P.execute(pool, %Q{}, []) == {:ok, %Q{}, %R{}}

    send(conn, :closed)
    assert_receive :disconnected
    assert_receive {:hi, ^conn}

    assert P.execute(pool, %Q{}, []) == {:ok, %Q{}, %R{}}

    assert [
             connect: [_],
             handle_execute: [%Q{}, [], _, :old],
             handle_info: [:closed, :old],
             disconnect: [^err, :old],
             connect: [_],
             handle_execute: [%Q{}, [], _, :new]
           ] = A.record(agent)
  end

  test "a connection a client holds stays with the client" do
    parent = self()
    err = DBConnection.ConnectionError.exception("closed")

    stack = [
      fn opts ->
        Process.put(:handle_info, true)
        send(opts[:parent], {:hi, self()})
        {:ok, :state}
      end,
      {:idle, :state},
      fn :closed, :state ->
        send(parent, :handled)
        {:disconnect, err}
      end,
      {:ok, %Q{}, %R{}, :state},
      {:idle, :state},
      {:ok, %Q{}, %R{}, :state}
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self())
    assert_receive {:hi, conn}

    P.run(pool, fn held ->
      send(conn, :closed)
      assert_receive :handled
      assert P.execute(held, %Q{}, []) == {:ok, %Q{}, %R{}}
    end)

    assert P.execute(pool, %Q{}, []) == {:ok, %Q{}, %R{}}

    assert [
             connect: [_],
             handle_status: _,
             handle_info: [:closed, :state],
             handle_execute: _,
             handle_status: _,
             handle_execute: _
           ] = A.record(agent)
  end

  test "a message the adapter ignores keeps the connection" do
    parent = self()

    stack = [
      fn opts ->
        Process.put(:handle_info, true)
        send(opts[:parent], {:hi, self()})
        {:ok, :state}
      end,
      {:ok, %Q{}, %R{}, :state},
      fn :noise, :state ->
        send(parent, :handled)
        :ok
      end,
      {:ok, %Q{}, %R{}, :state}
    ]

    {:ok, agent} = A.start_link(stack)
    {:ok, pool} = P.start_link(agent: agent, parent: self())
    assert_receive {:hi, conn}
    assert P.execute(pool, %Q{}, []) == {:ok, %Q{}, %R{}}

    send(conn, :noise)
    assert_receive :handled
    assert P.execute(pool, %Q{}, []) == {:ok, %Q{}, %R{}}

    assert [
             connect: [_],
             handle_execute: _,
             handle_info: [:noise, :state],
             handle_execute: _
           ] = A.record(agent)
  end
end
