defmodule GenStage.DemandDispatcherTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  alias GenStage.DemandDispatcher, as: D

  @default_shuffle_flag false

  defp dispatcher(opts) do
    shuffle_demand = Keyword.get(opts, :shuffle_demands_on_first_dispatch, false)
    max_demand = Keyword.get(opts, :max_demand)
    {:ok, {[], 0, 0, ^max_demand, ^shuffle_demand} = state} = D.init(opts)
    state
  end

  test "subscribes and cancels" do
    pid = self()
    ref = make_ref()
    disp = dispatcher([])

    {:ok, 0, disp} = D.subscribe([], {pid, ref}, disp)
    assert disp == {[{0, pid, ref}], 0, 0, nil, @default_shuffle_flag}

    {:ok, 0, disp} = D.cancel({pid, ref}, disp)
    assert disp == {[], 0, 0, nil, @default_shuffle_flag}
  end

  test "subscribes, asks and cancels" do
    pid = self()
    ref = make_ref()
    disp = dispatcher([])

    # Subscribe, ask and cancel and leave some demand
    {:ok, 0, disp} = D.subscribe([], {pid, ref}, disp)
    assert disp == {[{0, pid, ref}], 0, 0, nil, @default_shuffle_flag}

    {:ok, 10, disp} = D.ask(10, {pid, ref}, disp)
    assert disp == {[{10, pid, ref}], 0, 0, 10, @default_shuffle_flag}

    {:ok, 0, disp} = D.cancel({pid, ref}, disp)
    assert disp == {[], 10, 0, 10, @default_shuffle_flag}

    # Subscribe, ask and cancel and leave the same demand
    {:ok, 0, disp} = D.subscribe([], {pid, ref}, disp)
    assert disp == {[{0, pid, ref}], 10, 0, 10, @default_shuffle_flag}

    {:ok, 0, disp} = D.ask(5, {pid, ref}, disp)
    assert disp == {[{5, pid, ref}], 5, 0, 10, @default_shuffle_flag}

    {:ok, 0, disp} = D.cancel({pid, ref}, disp)
    assert disp == {[], 10, 0, 10, @default_shuffle_flag}

    # Now attempt to dispatch with no consumers
    {:ok, [:a, :b, :c], disp} = D.dispatch([:a, :b, :c], 3, disp)
    assert disp == {[], 7, 3, 10, @default_shuffle_flag}

    {:ok, _, disp} = D.dispatch(Enum.to_list(1..10), 10, disp)
    assert disp == {[], 0, 10, 10, @default_shuffle_flag}

    # Buffered events are asked for again
    {:ok, 0, disp} = D.subscribe([], {pid, ref}, disp)
    {:ok, 5, disp} = D.ask(5, {pid, ref}, disp)
    assert disp == {[{5, pid, ref}], 0, 5, 10, @default_shuffle_flag}
  end

  test "subscribes, asks, cancels, and asks buffered events before pending ones" do
    pid = self()
    ref1 = make_ref()
    ref2 = make_ref()
    ref3 = make_ref()
    disp = dispatcher([])

    # Two consumers ask and cancel
    {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)
    {:ok, 1, disp} = D.ask(1, {pid, ref1}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref2}, disp)
    {:ok, 1, disp} = D.ask(1, {pid, ref2}, disp)
    {:ok, 0, disp} = D.cancel({pid, ref1}, disp)
    {:ok, 0, disp} = D.cancel({pid, ref2}, disp)
    assert disp == {[], 2, 0, 1, @default_shuffle_flag}

    # One of the pending events arrives and is buffered
    {:ok, [:a], disp} = D.dispatch([:a], 1, disp)
    assert disp == {[], 1, 1, 1, @default_shuffle_flag}

    # A new consumer asks, the buffered event must be asked for
    {:ok, 0, disp} = D.subscribe([], {pid, ref3}, disp)
    {:ok, 1, disp} = D.ask(1, {pid, ref3}, disp)
    assert disp == {[{1, pid, ref3}], 1, 0, 1, @default_shuffle_flag}

    # The stage takes it from the buffer
    {:ok, [], disp} = D.dispatch([:a], 1, disp)
    assert_received {:"$gen_consumer", {_, ^ref3}, [:a]}

    # The next ask is satisfied by the remaining pending event
    {:ok, 0, disp} = D.ask(1, {pid, ref3}, disp)
    assert disp == {[{1, pid, ref3}], 0, 0, 1, @default_shuffle_flag}
  end

  test "subscribes twice, asks twice and cancel one" do
    pid = self()
    ref1 = make_ref()
    ref2 = make_ref()
    disp = dispatcher([])

    # Subscribe twice and ask twice
    {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)
    {:ok, 3, disp} = D.ask(3, {pid, ref1}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref2}, disp)
    {:ok, 3, disp} = D.ask(3, {pid, ref2}, disp)
    assert disp == {[{3, pid, ref1}, {3, pid, ref2}], 0, 0, 3, @default_shuffle_flag}

    # Cancel and leave some demand
    {:ok, 0, disp} = D.cancel({pid, ref1}, disp)
    assert disp == {[{3, pid, ref2}], 3, 0, 3, @default_shuffle_flag}

    # Send events for both subscriptions
    {:ok, [:d, :e], disp} = D.dispatch([:a, :b, :c, :d, :e], 5, disp)
    assert disp == {[{0, pid, ref2}], 1, 2, 3, @default_shuffle_flag}
  end

  test "subscribes, asks and dispatches" do
    pid = self()
    ref = make_ref()
    disp = dispatcher([])
    {:ok, 0, disp} = D.subscribe([], {pid, ref}, disp)

    {:ok, 3, disp} = D.ask(3, {pid, ref}, disp)
    assert disp == {[{3, pid, ref}], 0, 0, 3, @default_shuffle_flag}

    {:ok, [], disp} = D.dispatch([:a], 1, disp)
    assert disp == {[{2, pid, ref}], 0, 0, 3, @default_shuffle_flag}
    assert_received {:"$gen_consumer", {_, ^ref}, [:a]}

    {:ok, 3, disp} = D.ask(3, {pid, ref}, disp)
    assert disp == {[{5, pid, ref}], 0, 0, 3, @default_shuffle_flag}

    {:ok, [:g, :h], disp} = D.dispatch([:b, :c, :d, :e, :f, :g, :h], 7, disp)
    assert disp == {[{0, pid, ref}], 0, 0, 3, @default_shuffle_flag}
    assert_received {:"$gen_consumer", {_, ^ref}, [:b, :c, :d, :e, :f]}

    {:ok, [:i, :j], disp} = D.dispatch([:i, :j], 2, disp)
    assert disp == {[{0, pid, ref}], 0, 0, 3, @default_shuffle_flag}
    refute_received {:"$gen_consumer", {_, ^ref}, _}
  end

  test "subscribes, asks multiple consumers" do
    pid = self()
    ref1 = make_ref()
    ref2 = make_ref()
    ref3 = make_ref()
    disp = dispatcher([])

    {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref2}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref3}, disp)

    {:ok, 4, disp} = D.ask(4, {pid, ref1}, disp)
    {:ok, 2, disp} = D.ask(2, {pid, ref2}, disp)
    {:ok, 3, disp} = D.ask(3, {pid, ref3}, disp)

    assert disp ==
             {[{4, pid, ref1}, {3, pid, ref3}, {2, pid, ref2}], 0, 0, 4, @default_shuffle_flag}

    {:ok, 2, disp} = D.ask(2, {pid, ref3}, disp)

    assert disp ==
             {[{5, pid, ref3}, {4, pid, ref1}, {2, pid, ref2}], 0, 0, 4, @default_shuffle_flag}

    {:ok, 4, disp} = D.ask(4, {pid, ref2}, disp)

    assert disp ==
             {[{6, pid, ref2}, {5, pid, ref3}, {4, pid, ref1}], 0, 0, 4, @default_shuffle_flag}
  end

  test "subscribes, asks and dispatches to multiple consumers" do
    pid = self()
    ref1 = make_ref()
    ref2 = make_ref()
    disp = dispatcher([])

    {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref2}, disp)

    {:ok, 3, disp} = D.ask(3, {pid, ref1}, disp)
    {:ok, 2, disp} = D.ask(2, {pid, ref2}, disp)
    assert disp == {[{3, pid, ref1}, {2, pid, ref2}], 0, 0, 3, @default_shuffle_flag}

    # One batch fits all
    {:ok, [], disp} = D.dispatch([:a, :b, :c, :d, :e], 5, disp)

    assert_received {:"$gen_consumer", {_, ^ref1}, [:a, :b, :c]}
    assert_received {:"$gen_consumer", {_, ^ref2}, [:d, :e]}

    {:ok, [:a, :b, :c], disp} = D.dispatch([:a, :b, :c], 3, disp)
    assert disp == {[{0, pid, ref1}, {0, pid, ref2}], 0, 0, 3, @default_shuffle_flag}
    refute_received {:"$gen_consumer", {_, _}, _}

    # Two batches with left over
    {:ok, 3, disp} = D.ask(3, {pid, ref1}, disp)
    {:ok, 3, disp} = D.ask(3, {pid, ref2}, disp)
    assert disp == {[{3, pid, ref1}, {3, pid, ref2}], 0, 0, 3, @default_shuffle_flag}

    {:ok, [], disp} = D.dispatch([:a, :b], 2, disp)
    assert disp == {[{3, pid, ref2}, {1, pid, ref1}], 0, 0, 3, @default_shuffle_flag}
    assert_received {:"$gen_consumer", {_, ^ref1}, [:a, :b]}

    {:ok, [], disp} = D.dispatch([:c, :d], 2, disp)
    assert disp == {[{1, pid, ref1}, {1, pid, ref2}], 0, 0, 3, @default_shuffle_flag}
    assert_received {:"$gen_consumer", {_, ^ref2}, [:c, :d]}

    # Eliminate the left-over
    {:ok, [:g], disp} = D.dispatch([:e, :f, :g], 3, disp)
    assert disp == {[{0, pid, ref1}, {0, pid, ref2}], 0, 0, 3, @default_shuffle_flag}
    assert_received {:"$gen_consumer", {_, ^ref1}, [:e]}
    assert_received {:"$gen_consumer", {_, ^ref2}, [:f]}
  end

  test "subscribes, asks and dispatches to multiple consumers with shuffled demands" do
    pid = self()
    ref1 = make_ref()
    ref2 = make_ref()
    disp = dispatcher(shuffle_demands_on_first_dispatch: true)

    {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref2}, disp)

    {:ok, 3, disp} = D.ask(3, {pid, ref1}, disp)
    {:ok, 3, disp} = D.ask(3, {pid, ref2}, disp)
    assert disp == {[{3, pid, ref1}, {3, pid, ref2}], 0, 0, 3, true}

    # demands should be shuffled after first dispatch
    {:ok, [], disp} = D.dispatch([:a, :b, :c, :d], 4, disp)

    # shuffled flag is reset to false after first dispatch
    {[{2, pid, second}, {0, pid, first}], 0, 0, 3, @default_shuffle_flag} = disp
    assert Enum.sort([first, second]) == Enum.sort([ref1, ref2])
    assert_received {:"$gen_consumer", {_, ^first}, [:a, :b, :c]}
    assert_received {:"$gen_consumer", {_, ^second}, [:d]}
  end

  test "shuffles demands on first dispatch keeping the highest demand first" do
    pid = self()

    for _ <- 1..20 do
      ref1 = make_ref()
      ref2 = make_ref()
      disp = dispatcher(shuffle_demands_on_first_dispatch: true)

      # Only the second consumer has asked
      {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)
      {:ok, 0, disp} = D.subscribe([], {pid, ref2}, disp)
      {:ok, 10, disp} = D.ask(10, {pid, ref2}, disp)

      {:ok, [], disp} = D.dispatch([:a], 1, disp)
      assert_received {:"$gen_consumer", {_, ^ref2}, [:a]}

      {:ok, [], _disp} = D.dispatch([:b], 1, disp)
      assert_received {:"$gen_consumer", {_, ^ref2}, [:b]}
    end
  end

  test "delivers info to current process" do
    pid = self()
    ref1 = make_ref()
    ref2 = make_ref()
    disp = dispatcher([])

    {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref2}, disp)
    {:ok, 3, disp} = D.ask(3, {pid, ref1}, disp)

    {:ok, notify_disp} = D.info(:hello, disp)
    assert disp == notify_disp
    assert_received :hello
  end

  test "warns on demand mismatch" do
    pid = self()
    ref1 = make_ref()
    ref2 = make_ref()
    disp = dispatcher(max_demand: 3)

    {:ok, 0, disp} = D.subscribe([], {pid, ref1}, disp)
    {:ok, 0, disp} = D.subscribe([], {pid, ref2}, disp)

    log =
      capture_log(fn ->
        {:ok, 4, disp} = D.ask(4, {pid, ref2}, disp)
        disp
      end)

    assert log =~ "GenStage producer DemandDispatcher expects a maximum demand of 3"
  end
end
