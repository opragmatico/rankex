defmodule RankexTest do
  use ExUnit.Case
  doctest Rankex

  @massive             1_000_000
  @massive_insert         10_000
  @massive_update         10_000
  @massive_delete         10_000
  @assert_sample_size      1_000
  @timed_sample_size         100
  @min_sample_size           100

  test "insert/3 and all_with/1" do
    Rankex.init()
    id1 = random_id()
    score1 = random_score()

    # assert empty
    assert [] == Rankex.all_with(score1)

    # assert positive 1
    Rankex.insert(id1, score1, "name#{id1}")
    assert [id1] == Rankex.all_with(score1)

    # assert unchanged
    id2 = id1 + 1
    score2 = score1 + 1
    Rankex.insert(id2, score2, "name#{id2}")
    assert [id1] == Rankex.all_with(score1)

    # assert positive 2
    id3 = id1 + 1
    Rankex.insert(id3, score1, "name#{id3}")
    assert [id1, id3] == Rankex.all_with(score1)
  end

  test "supervised tables are shared by all processes until the supervisor stops" do
    start_supervisor([Rankex, {Rankex, name: :rankex_named}], :one_for_one)
    id1 = 1001

    # the table does not belong to the process that uses it
    Task.await(Task.async(fn -> Rankex.insert(id1, 30, "default") end))
    Task.await(Task.async(fn -> Rankex.insert(:rankex_named, id1, 10, "named") end))
    assert [{{30, id1}, "default"}] == Rankex.top(5)
    assert [{{10, id1}, "named"}] == Rankex.top(:rankex_named, 5, :tuples)

    stop_supervised(:rankings)
    assert :undefined == Rankex.size()
    assert :undefined == Rankex.size(:rankex_named)
  end

  test "supervised table is kept when the supervisor restarts all its children" do
    silence_logs()
    other = %{id: :other, start: {Agent, :start_link, [fn -> nil end]}}
    supervisor = start_supervisor([{Rankex, name: :rankex_named}, other], :one_for_all)
    Rankex.insert(:rankex_named, 1001, 30, "name1")

    pid = child_pid(supervisor, :other)
    Process.exit(pid, :kill)
    wait_until(fn -> child_pid(supervisor, :other) not in [pid, :restarting] end)
    assert [{{30, 1001}, "name1"}] == Rankex.top(:rankex_named, 5, :tuples)
  end

  test "supervisor does not start when the table belongs to another process" do
    silence_logs()
    Process.flag(:trap_exit, true)
    Rankex.init(:rankex_named)
    Rankex.insert(:rankex_named, 1001, 30, "name1")

    assert {:error, {:shutdown, {:failed_to_start_child, {Rankex, :rankex_named}, _reason}}} =
      Supervisor.start_link([{Rankex, name: :rankex_named}], strategy: :one_for_one)
    assert 1 == Rankex.size(:rankex_named)
  end

  test "insert_all/1 and top/1" do
    Rankex.init()

    %{id_score_list: id_score_list} = fixture(@min_sample_size)

    # assert empty
    assert 0 == Rankex.size()
    top = Rankex.top(@min_sample_size)
    assert [] == top

    records = for {id, score} <- id_score_list, do: {{score, id}, "name#{id}"}
    Rankex.insert_many(records)

    # assert inserted with top
    top = Rankex.top(length(records))
    assert is_list(top)
    assert top == Enum.sort_by(records, &(elem(&1, 0)), :desc)

    # assert top half
    half_length = div(length(records), 2)
    top = Rankex.top(half_length)
    first_half =
      records
      |> Enum.sort_by(&(elem(&1, 0)), :desc)
      |> Enum.take(half_length)

    assert is_list(top)
    assert top == first_half
  end

  test "insert/3, position_in/2 and position_by_id/1" do
    Rankex.init()
    %{
      id_score_list: id_score_list,
      score_pos_map: score_pos_map,
      id_pos_map: id_pos_map
    } = fixture(@min_sample_size)

    # empty
    assert 0 == Rankex.size()
    # insert each
    Enum.each(id_score_list, fn {id, score} -> Rankex.insert(id, score, "name#{id}") end)
    # tests each
    Enum.each(id_score_list,
      fn {id, score} ->
        position1 = Rankex.position_in(score, @min_sample_size)
        position2 = Rankex.position_by_id(id)

        assert position1 == position2
        assert Enum.any?(Map.get(score_pos_map, score), fn pos -> pos == position1 end)
        if Map.get(id_pos_map, id) == position2 do
          assert Enum.any?(Rankex.all_with(score), &(&1 == id))
        end
      end)
  end

  test "position_in/2 returns nil when the ranking is empty" do
    Rankex.init()
    assert nil == Rankex.position_in(10, 5)
  end

  test "position_in/2 returns nil when the score is not within max_walk" do
    Rankex.init()
    [id1, id2, id3] = [1001, 1002, 1003]
    Rankex.insert_many([{{30, id1}, "name1"}, {{20, id2}, "name2"}, {{10, id3}, "name3"}])

    assert 3 == Rankex.position_in(10, 3)
    assert nil == Rankex.position_in(10, 2)
    # absent scores: above the leader, between items and below the last one
    assert nil == Rankex.position_in(40, 3)
    assert nil == Rankex.position_in(25, 3)
    assert nil == Rankex.position_in(5, 10)
  end

  test "position_in walks the whole ranking without max_walk" do
    Rankex.init()
    Rankex.init(:rankex_named)
    assert nil == Rankex.position_in(10)
    assert nil == Rankex.position_in(:rankex_named, 10)

    for id <- 1..1_000 do
      Rankex.insert(id, id, "default")
      Rankex.insert(:rankex_named, id, id * 2, "named")
    end

    assert 1 == Rankex.position_in(1_000)
    assert 1_000 == Rankex.position_in(1)
    assert 1_000 == Rankex.position_in(1.0)
    assert nil == Rankex.position_in(0)
    assert nil == Rankex.position_in(999, 1)
    assert 2 == Rankex.position_in(999, 2)

    assert 1_000 == Rankex.position_in(:rankex_named, 2)
    assert nil == Rankex.position_in(:rankex_named, 1)
    assert 1_000 == Rankex.position_in(:rankex_named, 2, 1_000)
    assert nil == Rankex.position_in(:rankex_named, 2, 999)
  end

  test "position_in/3 uses the named table" do
    Rankex.init()
    Rankex.init(:rankex_named)
    [id1, id2] = [1001, 1002]
    Rankex.insert(:rankex_named, id1, 30, "name1")
    Rankex.insert(:rankex_named, id2, 20, "name2")

    assert 2 == Rankex.position_in(:rankex_named, 20, 10)
    assert nil == Rankex.position_in(20, 10)
  end

  test "tied scores share the same position" do
    Rankex.init()
    [id1, id2, id3, id4, id5] = ids = [1001, 1002, 1003, 1004, 1005]
    Rankex.insert_many([
      {{30, id1}, "name1"},
      {{20, id2}, "name2"},
      {{20.0, id3}, "name3"},
      {{20, id4}, "name4"},
      {{10, id5}, "name5"}
    ])

    assert 1 == Rankex.position_in(30, 10)
    assert 2 == Rankex.position_in(20, 10)
    assert 2 == Rankex.position_in(20.0, 10)
    assert 5 == Rankex.position_in(10, 10)
    assert [1, 2, 2, 2, 5] == Enum.map(ids, &Rankex.position_by_id/1)

    # a tie is found even when max_walk cuts it
    assert 2 == Rankex.position_in(20, 2)
  end

  test "[float score] insert/3, position_in/2 and position_by_id/1" do
    Rankex.init()
    id1 = random_id()
    score1 = 100.0001
    id2 = random_id()
    score2 = 100.0500

    assert nil == Rankex.position_by_id(id1)
    assert nil == Rankex.position_by_id(id2)
    Rankex.insert(id1, score1, "name#{id1}")
    Rankex.insert(id2, score2, "name#{id2}")
    assert 2 == Rankex.position_in(score1, 10)
    assert 1 == Rankex.position_in(score2, 10)
    assert 2 == Rankex.position_by_id(id1)
    assert 1 == Rankex.position_by_id(id2)
  end

  test "update/4, position_in/2 and position_by_id/1" do
    Rankex.init()
    id1 = random_id()
    id2 = random_id()
    id3 = random_id()
    score1 = random_score()
    score2 = score1 + 1
    score3 = score1 - 1

    assert nil == Rankex.position_by_id(id1)
    assert nil == Rankex.position_by_id(id2)
    assert nil == Rankex.position_by_id(id3)
    Rankex.insert(id1, score1, "name#{id1}")
    Rankex.insert(id2, score2, "name#{id2}")
    Rankex.insert(id3, score3, "name#{id3}")
    assert 2 == Rankex.position_in(score1, 10)
    assert 1 == Rankex.position_in(score2, 10)
    assert 3 == Rankex.position_in(score3, 10)
    assert 2 == Rankex.position_by_id(id1)
    assert 1 == Rankex.position_by_id(id2)
    assert 3 == Rankex.position_by_id(id3)

    Rankex.update(id3, score3, score2+1, "name#{id3}")
    score3 = score2+1
    assert 3 == Rankex.position_in(score1, 10)
    assert 2 == Rankex.position_in(score2, 10)
    assert 1 == Rankex.position_in(score3, 10)
    assert 3 == Rankex.position_by_id(id1)
    assert 2 == Rankex.position_by_id(id2)
    assert 1 == Rankex.position_by_id(id3)
  end

  test "[index] insert replaces the previous entry of the id" do
    Rankex.init(:rankex_named, index: true)
    [id1, id2] = [1001, 1002]
    assert true == Rankex.insert(:rankex_named, id1, 30, "name1")
    assert true == Rankex.insert(:rankex_named, id2, 40, "name2")
    assert true == Rankex.insert(:rankex_named, id1, 50, "changed")
    assert [{{50, id1}, "changed"}, {{40, id2}, "name2"}] == Rankex.top(:rankex_named, 5, :tuples)

    # same score, only the detail changes, also when it is an equal float
    assert true == Rankex.insert(:rankex_named, id1, 50, "name1")
    assert true == Rankex.insert(:rankex_named, id1, 50.0, "name1")
    assert [{{50.0, id1}, "name1"}, {{40, id2}, "name2"}] == Rankex.top(:rankex_named, 5, :tuples)
    assert true == Rankex.insert(:rankex_named, id1, 10, "name1")
    assert [{{40, id2}, "name2"}, {{10, id1}, "name1"}] == Rankex.top(:rankex_named, 5, :tuples)
  end

  test "[index] insert_many keeps the last entry of each id" do
    Rankex.init(:rankex_named, index: true)
    [id1, id2] = [1001, 1002]
    Rankex.insert(:rankex_named, id1, 10, "old")
    assert true == Rankex.insert_many(:rankex_named, [
      {{30, id1}, "name1"}, {{40, id2}, "old"}, {{20, id2}, "name2"}
    ])
    assert [{{30, id1}, "name1"}, {{20, id2}, "name2"}] == Rankex.top(:rankex_named, 5, :tuples)
  end

  test "[index] update with a wrong previous score does not duplicate the item" do
    Rankex.init(:rankex_named, index: true)
    id1 = 1001
    assert true == Rankex.update(:rankex_named, id1, 0, 30, "name1")
    assert true == Rankex.update(:rankex_named, id1, 20, 50, "name1")
    assert [{{50, id1}, "name1"}] == Rankex.top(:rankex_named, 5, :tuples)
    assert true == Rankex.update(:rankex_named, id1, 50, 40, "name1")
    assert [{{40, id1}, "name1"}] == Rankex.top(:rankex_named, 5, :tuples)
  end

  test "[index] concurrent inserts leave each id only once" do
    Rankex.init(:rankex_named, index: true)
    ids = [1001, 1002, 1003]

    1..8
    |> Enum.map(fn _ ->
      Task.async(fn ->
        for _ <- 1..500, do: Rankex.insert(:rankex_named, Enum.random(ids), random_score(), "name")
      end)
    end)
    |> Enum.each(&Task.await/1)

    ranking = Rankex.top(:rankex_named, 5, :map_list)
    assert ids == ranking |> Enum.map(&(&1.id)) |> Enum.sort()
    for item <- ranking, do: assert item.score == Rankex.score_by_id(:rankex_named, item.id)
  end

  test "score_by_id, position_by_id and delete_by_id with and without index" do
    for opts <- [[], [index: true]] do
      Rankex.init(:rankex_named, opts)
      [id1, id2, unknown_id] = [1001, 1002, 1003]
      Rankex.insert(:rankex_named, id1, 30, "name1")
      Rankex.insert(:rankex_named, id2, 0, "name2")

      assert 30 == Rankex.score_by_id(:rankex_named, id1)
      assert 0 == Rankex.score_by_id(:rankex_named, id2)
      assert nil == Rankex.score_by_id(:rankex_named, unknown_id)
      assert 2 == Rankex.position_by_id(:rankex_named, id2)
      assert nil == Rankex.position_by_id(:rankex_named, unknown_id)

      assert true == Rankex.delete_by_id(:rankex_named, id1)
      assert false == Rankex.delete_by_id(:rankex_named, id1)
      assert 1 == Rankex.position_by_id(:rankex_named, id2)
      assert false == Rankex.delete(:rankex_named, id2, 10)
      assert 0 == Rankex.score_by_id(:rankex_named, id2)
      assert true == Rankex.delete(:rankex_named, id2, 0)
      assert nil == Rankex.score_by_id(:rankex_named, id2)
      assert 0 == Rankex.size(:rankex_named)
      :ets.delete(:rankex_named)
    end
  end

  test "position_by_id/1 beyond the positions it walks" do
    Rankex.init()
    size = 10_100
    Rankex.insert_many(for id <- 1..size, do: {{id, id}, "name"})
    for position <- [1, 9_999, 10_000, 10_001, size] do
      assert position == Rankex.position_by_id(size - position + 1)
    end
  end

  test "supervised table with index" do
    start_supervisor([{Rankex, index: true}], :one_for_one)
    id1 = 1001
    Rankex.insert(id1, 30, "name1")
    Rankex.insert(id1, 50, "name1")
    assert [{{50, id1}, "name1"}] == Rankex.top(5)
    assert 50 == Rankex.score_by_id(id1)

    # the same table created without index does not use the old one
    stop_supervised(:rankings)
    Rankex.init()
    Rankex.insert(id1, 10, "name1")
    assert 10 == Rankex.score_by_id(id1)
    assert true == Rankex.delete_by_id(id1)
  end

  test "leader/0" do
    Rankex.init()
    %{id_score_list: id_score_list, sorted_list: sorted_list} = fixture(@min_sample_size)

    for {id, score} <- id_score_list, do: {{score, id}, "name#{id}"}
    |> Rankex.insert_many()

    {leader_id, leader_score} = hd(sorted_list)
    assert Rankex.leader().id == leader_id
    assert Rankex.leader().score == leader_score
  end

  test "delete/2 and position_by_id/1" do
    Rankex.init()
    id1 = random_id()
    score = random_score()

    Rankex.insert(id1, score, "name#{id1}")
    assert 1 == Rankex.position_by_id(id1)
    Rankex.delete(id1, score)
    assert nil == Rankex.position_by_id(id1)
  end

  test "delete/2 returns false and keeps the item when the previous score is wrong" do
    Rankex.init()
    id1 = 1001
    unknown_id = 1002
    Rankex.insert(id1, 30, "name1")

    assert false == Rankex.delete(id1, 20)
    assert false == Rankex.delete(unknown_id, 30)
    assert [{{30, id1}, "name1"}] == Rankex.top(5)

    assert true == Rankex.delete(id1, 30)
    assert false == Rankex.delete(id1, 30)
    assert [] == Rankex.top(5)
  end

  test "update/4 adds the item when it is not in the ranking" do
    Rankex.init()
    id1 = 1001
    id2 = 1002
    Rankex.insert(id1, 30, "name1")

    assert true == Rankex.update(id2, 0, 50, "name2")
    assert [{{50, id2}, "name2"}, {{30, id1}, "name1"}] == Rankex.top(5)

    assert true == Rankex.update(id2, 50, 20, "changed")
    assert [{{30, id1}, "name1"}, {{20, id2}, "changed"}] == Rankex.top(5)
    # same score, only the detail changes
    assert true == Rankex.update(id2, 20, 20, "name2")
    assert [{{30, id1}, "name1"}, {{20, id2}, "name2"}] == Rankex.top(5)
  end

  test "update/5 and delete/3 use the named table" do
    Rankex.init()
    Rankex.init(:rankex_named)
    id1 = 1001
    Rankex.insert(id1, 30, "default")
    Rankex.insert(:rankex_named, id1, 10, "named")

    assert true == Rankex.update(:rankex_named, id1, 10, 50, "named")
    assert false == Rankex.delete(:rankex_named, id1, 10)
    assert true == Rankex.delete(:rankex_named, id1, 50)
    assert 0 == Rankex.size(:rankex_named)
    assert [{{30, id1}, "default"}] == Rankex.top(5)
  end

  test "[float score] top/1 (:tuples)" do
    Rankex.init()
    id1 = random_id()
    id2 = random_id()
    score1 = random_score() / 100
    score2 = score1 + 0.0001
    detail1 = "name#{id1}"
    detail2 = "name#{id2}"

    Rankex.insert(id1, score1, detail1)
    assert Rankex.top(5) == [{{score1, id1}, detail1}]
    Rankex.insert(id2, score2, detail2)
    assert Rankex.top(5) == [{{score2, id2}, detail2}, {{score1, id1}, detail1}]

    Rankex.delete(id2, score2)
    assert Rankex.top(5) == [{{score1, id1}, detail1}]
  end

  test "top/1 (:tuples)" do
    Rankex.init()
    id1 = random_id()
    id2 = random_id()
    score1 = random_score()
    score2 = score1 + 1
    detail1 = "name#{id1}"
    detail2 = "name#{id2}"

    Rankex.insert(id1, score1, detail1)
    assert Rankex.top(5) == [{{score1, id1}, detail1}]
    Rankex.insert(id2, score2, detail2)
    assert Rankex.top(5) == [{{score2, id2}, detail2}, {{score1, id1}, detail1}]

    Rankex.delete(id2, score2)
    assert Rankex.top(5) == [{{score1, id1}, detail1}]
  end

  test "top/2 (:map_list)" do
    Rankex.init()
    id1 = random_id()
    id2 = random_id()
    score1 = random_score()
    score2 = score1 + 1
    detail1 = "name#{id1}"
    detail2 = "name#{id2}"

    Rankex.insert(id1, score1, detail1)
    ranking = Rankex.top(5, :map_list)
    first = hd(ranking)

    assert length(ranking) == 1
    assert first.id == id1
    assert first.score == score1
    assert first.detail == detail1

    Rankex.insert(id2, score2, detail2)
    ranking = Rankex.top(5, :map_list)
    [first, second | _] = ranking

    assert length(ranking) == 2
    assert first.id == id2
    assert first.score == score2
    assert first.detail == detail2
    assert second.id == id1
    assert second.score == score1
    assert second.detail == detail1

    Rankex.delete(id2, score2)
    ranking = Rankex.top(5, :map_list)
    first = hd(ranking)

    assert length(ranking) == 1
    assert first.id == id1
    assert first.score == score1
    assert first.detail == detail1
  end

  test "top/2 (:position_map)" do
    Rankex.init()
    id1 = random_id()
    id2 = random_id()
    score1 = random_score()
    score2 = score1 + 1
    detail1 = "name#{id1}"
    detail2 = "name#{id2}"

    Rankex.insert(id1, score1, detail1)
    ranking = Rankex.top(5, :position_map)

    assert is_map(ranking)
    assert nil != Map.get(ranking, 1)
    first = Map.get(ranking, 1)
    assert first.id == id1
    assert first.score == score1
    assert first.detail == detail1

    Rankex.insert(id2, score2, detail2)
    ranking = Rankex.top(5, :position_map)
    assert is_map(ranking)
    assert nil != Map.get(ranking, 1)
    assert nil != Map.get(ranking, 2)
    first = Map.get(ranking, 1)
    second = Map.get(ranking, 2)

    assert first.score == score2
    assert first.detail == detail2
    assert second.id == id1
    assert second.score == score1
    assert second.detail == detail1

    Rankex.delete(id2, score2)
    ranking = Rankex.top(5, :position_map)

    assert nil != Map.get(ranking, 1)
    first = Map.get(ranking, 1)
    assert first.id == id1
    assert first.score == score1
    assert first.detail == detail1
  end

  test "top/2 (:score_position_map)" do
    Rankex.init()
    id1 = random_id()
    id2 = random_id()
    score1 = random_score()
    score2 = score1 + 1
    detail1 = "name#{id1}"
    detail2 = "name#{id2}"

    Rankex.insert(id1, score1, detail1)
    ranking = Rankex.top(5, :score_position_map)
    assert is_map(ranking)

    first = Map.get(ranking, score1)
    assert not is_nil(first)
    assert first.id == id1
    assert first.position == 1
    assert first.detail == detail1

    Rankex.insert(id2, score2, detail2)
    ranking = Rankex.top(5, :score_position_map)
    assert is_map(ranking)

    first = Map.get(ranking, score2)
    second = Map.get(ranking, score1)
    assert not is_nil(first)
    assert not is_nil(second)
    assert first.id == id2
    assert first.position == 1
    assert first.detail == detail2
    assert second.id == id1
    assert second.position == 2
    assert second.detail == detail1

    Rankex.delete(id2, score2)
    ranking = Rankex.top(5, :score_position_map)
    assert is_map(ranking)

    first = Map.get(ranking, score1)
    assert not is_nil(first)
    assert first.id == id1
    assert first.position == 1
    assert first.detail == detail1
  end

  test "top/2 returns an empty collection of each format when the ranking is empty" do
    Rankex.init()
    assert [] == Rankex.top(5, :tuples)
    assert [] == Rankex.top(5, :map_list)
    assert %{} == Rankex.top(5, :position_map)
    assert %{} == Rankex.top(5, :score_position_map)
  end

  test "top/2 (:score_position_map) keeps all tied items" do
    Rankex.init()
    [id1, id2, id3, id4, id5] = [1001, 1002, 1003, 1004, 1005]
    Rankex.insert_many([
      {{30, id1}, "name1"},
      {{20, id2}, "name2"},
      {{20, id3}, "name3"},
      {{20, id4}, "name4"},
      {{10, id5}, "name5"}
    ])

    # tied items are listed from the highest to the lowest id
    assert Rankex.top(10, :score_position_map) == %{
      30 => %{id: id1, detail: "name1", position: 1, tied: []},
      20 => %{id: id4, detail: "name4", position: 2, tied: [
        %{id: id3, detail: "name3", position: 2},
        %{id: id2, detail: "name2", position: 2}
      ]},
      10 => %{id: id5, detail: "name5", position: 5, tied: []}
    }

    # only the top N are listed
    assert %{20 => %{id: ^id4, position: 2, tied: [%{id: ^id3}]}} =
      Rankex.top(3, :score_position_map)
  end

  test "top/2 (:score_position_map) shares the position among equal integer and float scores" do
    Rankex.init()
    [id1, id2, id3] = [1001, 1002, 1003]
    Rankex.insert_many([{{20, id1}, "name1"}, {{20.0, id2}, "name2"}, {{10, id3}, "name3"}])

    ranking = Rankex.top(10, :score_position_map)
    assert Map.get(ranking, 20.0).position == 1
    assert Map.get(ranking, 20).position == 1
    assert Map.get(ranking, 10).position == 3
  end

  test "timed massive insert/3 for #{@massive_insert} items" do
    Rankex.init()
    t0 = NaiveDateTime.utc_now
    _scores = insert_random_scores(@massive_insert)
    t1 = NaiveDateTime.utc_now

    duration = NaiveDateTime.diff(t1, t0, :millisecond)

    IO.inspect "insert/3 for #{@massive_insert} items: #{duration}ms"
    assert duration < 1000
  end

  test "timed massive position_in/2 for #{@timed_sample_size} items" do
    Rankex.init()
    duration = positions_profiling(@timed_sample_size)
    IO.inspect "position_in/2 for #{@timed_sample_size} items: #{duration}ms"
    assert duration < 1000
  end

  test "timed massive update/3 (1mi)" do
    Rankex.init()
    scores = insert_random_scores(@massive_update)
    t0 = NaiveDateTime.utc_now
    Enum.each(scores,
      fn {score, id} ->
        Rankex.update(id, score, score+Enum.random(1..100000), "name#{id}")
      end)
    t1 = NaiveDateTime.utc_now

    duration = NaiveDateTime.diff(t1, t0, :millisecond)

    IO.inspect "update/4 for #{@massive_update} items: #{duration}ms"
    assert duration < 1000
  end

  test "timed massive delete/2 (1mi)" do
    Rankex.init()
    scores = insert_random_scores(@massive_delete)
    t0 = NaiveDateTime.utc_now
    Enum.each(scores,
      fn {score, id} ->
        Rankex.delete(id, score)
      end)
    t1 = NaiveDateTime.utc_now
    assert [] == Rankex.top(10)

    duration = NaiveDateTime.diff(t1, t0, :millisecond)

    IO.inspect "delete/2 for #{@massive_delete} items: #{duration}ms"
    assert duration < 1000
  end

  test "massive insert/3 (1mi) and position_in/2 for #{@assert_sample_size} items" do
    Rankex.init()
    duration = positions_profiling(@assert_sample_size, true)
    IO.inspect "position_in/1 for #{@assert_sample_size} items: #{duration}ms"
  end

  #
  # Internal
  #
  defp start_supervisor(children, strategy) do
    start_supervised!(%{
      id: :rankings,
      start: {Supervisor, :start_link, [children, [strategy: strategy]]},
      type: :supervisor
    })
  end

  defp child_pid(supervisor, id) do
    {_id, pid, _type, _modules} = List.keyfind(Supervisor.which_children(supervisor), id, 0)
    pid
  end

  defp silence_logs do
    %{level: level} = :logger.get_primary_config()
    :logger.set_primary_config(:level, :none)
    on_exit(fn -> :logger.set_primary_config(:level, level) end)
  end

  defp wait_until(condition, retries \\ 100) do
    cond do
      condition.() -> :ok
      retries == 0 -> flunk("condition not met in time")
      true ->
        Process.sleep(10)
        wait_until(condition, retries - 1)
    end
  end

  defp random_id, do: Enum.random(10_000_000_000_000_000..99_999_999_999_999_999)
  defp random_score(size \\ :normal)
  defp random_score(:normal), do: Enum.random(-100_000_000..100_000_000)
  defp random_score(:small), do: Enum.random(-10..10)

  defp fixture(size) do
    score_range = if size < 1000, do: :small, else: :normal
    id_score_list = for _i <- 1..size, do: {random_id(), random_score(score_range)}
    sorted_list = Enum.sort(id_score_list,
      fn {id1, score1}, {id2, score2} ->
        score1 > score2 or (score1 == score2 and id1 > id2)
      end)

    score_pos_map =
      sorted_list
      |> Enum.with_index(1)
      |> Enum.reduce(Map.new(),
          fn {{_id, score}, pos}, acc ->
            Map.update(acc, score, [pos], fn current_list -> current_list ++ [pos] end)
          end)

    id_pos_map =
      sorted_list
      |> Enum.with_index(1)
      |> Enum.into(Map.new(), fn {{id, _score}, pos} -> {id, pos} end)

    %{
      id_score_list: id_score_list,
      id_pos_map: id_pos_map,
      score_pos_map: score_pos_map,
      sorted_list: sorted_list
    }
  end

  defp insert_random_scores(amount) do
    for _i <- 1..amount do
      id = random_id()
      score = random_score()
      Rankex.insert(id, score, "name#{id}")
      {score, id}
    end
  end

  defp positions_profiling(sample_size, do_assert? \\ false) do
    topN =
      insert_random_scores(@massive)
      |> Enum.sort_by(&(elem(&1, 0)), :desc)
      |> Enum.take(sample_size)

    t0 = NaiveDateTime.utc_now

    Enum.reduce(topN, 1,
      fn {score, id}, position ->
        if do_assert? do
          if position != Rankex.position_in(score, sample_size) do
            same_score_ids = Rankex.all_with(score)
            assert Enum.any?(same_score_ids, fn id_table -> id_table == id end)
          end
        else
          Rankex.position_in(score, sample_size)
        end
      end)

    t1 = NaiveDateTime.utc_now

    NaiveDateTime.diff(t1, t0, :millisecond)
  end
end
