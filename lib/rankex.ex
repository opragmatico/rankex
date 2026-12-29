defmodule Rankex do
  @moduledoc """
  A ranking/leaderboard library for Elixir based on ETS.

  It's leveraged on ETS ordered set once it can also order some kinds of records
  with a tuple as key.

  This way all operations regarding sorting is given for granted within a bulletproof cache.

  For performance reasons, update and delete operations require the previous score which
  should be already stored in users cache.

  Supports:

    - Fast insertion
    - Fast update
    - Fast delete
    - Position by score (thousand reads in 300ms) or id
    - Detail field that might be used for rank names or other info
    - All with operation for tied score
    - Multiple tables
    - Top N results in different formats:
      - :tuples : [{{score, id}, detail}, ...]
      - :map_list : [%{id: id, detail: detail, score: score}, ...]
      - :position_map : %{1 => %{id: id, detail: detail, score: score}, 2 => ...}
      - :score_position_map : %{score_value => %{id: id, detail: detail, position: position, tied: tied}, ...}

  # Usage

  Add the rankings to your supervision tree:

      children = [
        Rankex,                 # default table
        {Rankex, name: :game}   # named table
      ]
      Supervisor.start_link(children, strategy: :one_for_one)

      Rankex.insert(1001, 30, "name1")
      Rankex.insert(:game, 1001, 30, "name1")

  Any process can then use them. The supervisor owns the tables, so they are kept in memory
  until it stops.

  # Index

  `{Rankex, name: :game, index: true}` also keeps the score of each id in a second table:

    - insert replaces the previous entry of the id, so there is no need for the previous score
    - an id is never left in the ranking twice, even when update gets a wrong previous score
    - score_by_id, delete_by_id and position_by_id find the id without scanning the ranking

  It takes more memory and makes insert, update and delete slower.

  # Benchmarking

  insert/3 for 10000 items: 30ms

  After inserting one million records:

  delete/2 for 10000 items: 7ms
  update/4 for 10000 items: 37ms
  position_in/1 for 1000 items: 310ms

  Running on Intel(R) Core(TM) i7-8550U CPU @ 1.80GHz and DDR4 2400 MT/s

  """
  @table :rankex_table
  @eot   :"$end_of_table"
  # position_by_id walks from the leader up to this position, then counting is faster
  @max_walk 10_000

  @doc """
  Child spec to start a ranking in a supervision tree.

  Options:
  name: table name (optional, uses the default table when not given).
  index: true to keep the score of each id in an index (optional, false when not given).

  The table belongs to the supervisor and there is no process for it. So it is kept when other
  children crash, and it is only deleted when the supervisor stops, not by terminating this child.
  """
  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.get(opts, :name, @table)},
      start: {__MODULE__, :start_link, [opts]}
    }
  end

  @doc """
  Creates the table for the supervisor that calls it and returns :ignore, as there is no
  process to start.

  Takes the same options as child_spec/1.
  """
  def start_link(opts \\ []) do
    table = Keyword.get(opts, :name, @table)
    # It runs in the supervisor, which already owns the table when it restarts its children.
    if :ets.info(table, :owner) != self(), do: init(table, opts)
    :ignore
  end

  @doc """
  Creates default table.

  The table is deleted when the process that calls init exits. To keep it in a supervision
  tree, see child_spec/1.
  """
  def init() do
    init(@table)
  end
  @doc """
  Creates named table.

  Options:
  index: true to keep the score of each id in an index (optional, false when not given).
  """
  def init(table, opts \\ []) do
    :ets.new(table, [:ordered_set, :named_table, :public])
    if Keyword.get(opts, :index, false) do
      :persistent_term.put({__MODULE__, table}, :ets.new(:rankex_index, [:set, :public]))
    else
      :persistent_term.erase({__MODULE__, table})
    end
    table
  end

  @doc """
  All items with certain score.
  """
  def all_with(score) do
    all_with(@table, score)
  end
  @doc """
  All items with certain score (in a named table).
  """
  def all_with(table, score) do
    :ets.match_object(table, {{score, :_}, :_})
    |> Enum.map(fn {{_score, id}, _detail} -> id end)
  end

  @doc """
  Deletes item from ranking.

  Returns false, without deleting anything, when the item is not in the ranking with
  `prev_score`.
  """
  def delete(id, prev_score) do
    delete(@table, id, prev_score)
  end
  @doc """
  Deletes item from ranking (of named table).
  """
  def delete(table, id, prev_score) do
    case :ets.take(table, {prev_score, id}) do
      [] ->
        false
      [{{score, _id}, _detail}] ->
        index = index(table)
        if index, do: :ets.delete_object(index, {id, score})
        true
    end
  end

  @doc """
  Deletes item from ranking with given id.

  Returns false when the id is not in the ranking. Without an index, this is much slower than
  delete/2 as it scans the ranking.
  """
  def delete_by_id(id) do
    delete_by_id(@table, id)
  end
  @doc """
  Deletes item from ranking with given id (of named table).
  """
  def delete_by_id(table, id) do
    score = score_by_id(table, id)
    score != nil and delete(table, id, score)
  end

  @doc """
  Inserts and sorts item on ranking.

  Params:
  id: integer, UUID, etc.
  new_score: integer or float
  detail: might be the name of a person on the raking or any other detail related to the id.

  With an index, it replaces the previous entry of the id.
  """
  def insert(id, new_score, detail) do
    insert(@table, id, new_score, detail)
  end
  @doc """
  Inserts and sorts item on ranking (of named table).
  """
  def insert(table, id, new_score, detail) do
    :ets.insert(table, {{new_score, id}, detail})
    index = index(table)
    prev_score = if index, do: swap_score(index, id, new_score)
    if prev_score != nil and prev_score != new_score, do: :ets.delete(table, {prev_score, id})
    true
  end

  @doc """
  Inserts and sorts many item on ranking.

  Params:
  list: [{{score, id}, detail}, ...]
  """
  def insert_many(record_list) do
    insert_many(@table, record_list)
  end
  @doc """
  Inserts and sorts item on ranking (of named table).
  """
  def insert_many(table, record_list) do
    if index(table) do
      Enum.each(record_list, fn {{score, id}, detail} -> insert(table, id, score, detail) end)
      true
    else
      :ets.insert(table, record_list)
    end
  end

  @doc """
  Returns a map with leader data or nil.
  """
  def leader() do
    leader(@table)
  end
  @doc """
  Returns a map with leader data or nil (of named table).
  """
  def leader(table) do
    record = :ets.last(table)
    if record != @eot do
      {score, id} = record
      %{
        id: id,
        score: score,
      }
    end
  end

  @doc """
  Updates score and position of an item on ranking, or adds the item when it is not there.

  `prev_score` must be the current score of an item that is already in the ranking.
  With any other score the previous entry is not found, so it is kept along with the new one,
  unless the ranking has an index.
  """
  def update(id, prev_score, new_score, detail) do
    update(@table, id, prev_score, new_score, detail)
  end
  @doc """
  Updates score and position of an item on ranking, or adds it (of named table).
  """
  def update(table, id, prev_score, new_score, detail) do
    delete(table, id, prev_score)
    insert(table, id, new_score, detail)
  end

  @doc """
  Gives the position/rank for an item with given score.

  Tied items share the same position, the best one among them: scores 30, 20, 20 and 10
  are in positions 1, 2, 2 and 4.

  Returns nil when there is no such score.

  It walks the ranking from the leader, so it takes longer for the last positions. See
  position_in/2 to limit it.
  """
  def position_in(score) do
    position_in(@table, score, :infinity)
  end
  @doc """
  Gives the position/rank for an item with given score, either in a named table or within the
  first `max_walk` positions:

      Rankex.position_in(:game, 30)
      Rankex.position_in(30, 100)

  Returns nil when there is no such score, or it is not within `max_walk`.
  """
  def position_in(table, score) when is_atom(table) do
    position_in(table, score, :infinity)
  end
  def position_in(score, max_walk) do
    position_in(@table, score, max_walk)
  end
  @doc """
  Gives the position/rank for an item with given score within the first `max_walk` positions
  (in named table).
  """
  def position_in(table, score, max_walk)
      when is_number(score) and (is_integer(max_walk) or max_walk == :infinity) do
    find_position(table, :ets.last(table), score, 1, max_walk)
  end

  @doc """
  Gives the position/rank for an item with given id.

  Without an index, this is much slower than position_in/2 as it scans the ranking.
  """
  def position_by_id(id) do
    position_by_id(@table, id)
  end
  @doc """
  Gives the position/rank for an item with given id (in named table).
  """
  def position_by_id(table, id) do
    score = score_by_id(table, id)
    if score, do: position_in(table, score, @max_walk) || count_position(table, score)
  end

  @doc """
  Gives the score of an item with given id or nil.

  Without an index, it scans the ranking.
  """
  def score_by_id(id) do
    score_by_id(@table, id)
  end
  @doc """
  Gives the score of an item with given id or nil (in named table).
  """
  def score_by_id(table, id) do
    index = index(table)
    if index do
      case :ets.lookup(index, id) do
        [{_id, score}] -> score
        [] -> nil
      end
    else
      case :ets.match(table, {{:"$1", id}, :_}, 1) do
        {[[score]], _cont} -> score
        @eot -> nil
      end
    end
  end

  @doc """
  Number of items in the ranking.
  """
  def size() do
    size(@table)
  end
  @doc """
  Number of items in the ranking (of named table).
  """
  def size(table) do
    :ets.info(table, :size)
  end
  @doc """
  Returns the top N items of the ranking.

  format for the modes:
  :tuples : [{{score, id}, detail}, ...]
  :map_list : [%{id: id, detail: detail, score: score}, ...]
  :position_map : %{1 => %{id: id, detail: detail, score: score}, 2 => ...}
  :score_position_map : %{score => %{id: id, detail: detail, position: position, tied: tied}, ...}

  On :score_position_map, `tied` lists the other items with the same score as
  [%{id: id, detail: detail, position: position}, ...] and is empty when there is no tie.
  All of them share the same position. Only items within the top N are listed.

  When the ranking is empty, returns [] for the list formats and %{} for the map formats.
  """
  def top(num, mode \\ :tuples) do
    top(@table, num, mode)
  end
  @doc """
  Returns the top N items of the ranking (for a named table).
  """
  def top(table, num, mode) do
    :ets.select_reverse(table, [{:_, [], [:"$_"]}], num)
    |> format_result(mode)
  end

  #
  # Internal
  #

  # The index is a table of {id, score}. Its reference is in persistent_term as it is read on
  # every write, even when the ranking has no index.
  defp index(table), do: :persistent_term.get({__MODULE__, table}, nil)

  # Sets the score of the id and returns the previous one, or nil. It is atomic, so when many
  # processes write the same id, each previous score is returned (and deleted) only once.
  defp swap_score(index, id, score) do
    case :ets.lookup(index, id) do
      [] ->
        if :ets.insert_new(index, {id, score}), do: nil, else: swap_score(index, id, score)
      [{_id, prev_score} = prev] ->
        replaced = :ets.select_replace(index, [{prev, [], [{:const, {id, score}}]}])
        if replaced == 1, do: prev_score, else: swap_score(index, id, score)
    end
  end

  defp count_position(table, score) do
    count_ms = [{
      {{:"$1", :_}, :_},
      [{:>, :"$1", {:const, score}}],
      [true]
    }]
    1 + :ets.select_count(table, count_ms)
  end

  # Walks down from the leader until the score is found. The first item found is the best
  # positioned among the tied ones. Any position is lower than :infinity, as atoms are greater
  # than numbers.
  defp find_position(_table, _key, _score, position, max_walk) when position > max_walk, do: nil
  defp find_position(_table, @eot, _score, _position, _max_walk), do: nil
  defp find_position(table, {current_score, _id} = key, score, position, max_walk) do
    cond do
      current_score > score ->
        find_position(table, :ets.prev(table, key), score, position + 1, max_walk)
      current_score == score ->
        position
      true ->
        nil
    end
  end

  defp format_result(@eot, mode) when mode in [:position_map, :score_position_map], do: %{}
  defp format_result(@eot, _mode), do: []
  defp format_result({records, _cont}, :tuples), do: records
  defp format_result({records, _cont}, :map_list) do
    Enum.map(records,
      fn {{score, id}, detail} ->
        %{
          id: id,
          detail: detail,
          score: score
        }
      end)
  end
  defp format_result({records, _cont}, :position_map) do
    Enum.reduce(records, {1, %{}},
      fn {{score, id}, detail}, {position, acc} ->
        new_acc =
          Map.put(acc, position,
            %{
              id: id,
              detail: detail,
              score: score
            })
        {position+1, new_acc}
      end)
    |> elem(1)
  end
  defp format_result({records, _cont}, :score_position_map) do
    records
    |> with_tied_positions()
    |> Enum.group_by(
      fn {{{score, _id}, _detail}, _position} -> score end,
      fn {{{_score, id}, detail}, position} -> %{id: id, detail: detail, position: position} end)
    |> Map.new(fn {score, [first | tied]} -> {score, Map.put(first, :tied, tied)} end)
  end

  # Pairs each record with its position, repeating the position for tied scores.
  defp with_tied_positions(records) do
    records
    |> Enum.with_index(1)
    |> Enum.map_reduce(nil,
      fn {{{score, _id}, _detail} = record, index}, previous ->
        position =
          case previous do
            {previous_score, previous_position} when previous_score == score -> previous_position
            _ -> index
          end
        {{record, position}, {score, position}}
      end)
    |> elem(0)
  end
end
