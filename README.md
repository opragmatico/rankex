# RankEx

A ranking/leaderboard library for Elixir based on ETS.

It maps score (integer or float) to a integer id or UUID along with any other 
data (name of the ranker). 

It's leveraged on ETS ordered set once it can also order some kinds of records 
with a tuple as key.

This way all operations regarding sorting is given for granted within a bulletproof cache.

For performance reasons, update and delete operations require the previous score which 
allows this mapping (id->score) to be stored in users cache without duplicity.
Delete returns false when the item is not there with that score, while update adds the item.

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

Tied scores share the best position among them: scores 30, 20, 20 and 10 are in positions 1, 2, 2 and 4.
  
# Usage

Add the rankings to your supervision tree:

```elixir
children = [
  Rankex,                 # default table
  {Rankex, name: :game}   # named table
]
Supervisor.start_link(children, strategy: :one_for_one)

Rankex.insert(1001, 30, "name1")
Rankex.insert(:game, 1001, 30, "name1")
```

Any process can then use them. The supervisor owns the tables, so they are kept in memory until it stops.

## Index

With `index: true`, the score of each id is also kept in a second table:

```elixir
{Rankex, name: :game, index: true}

Rankex.insert(:game, 1001, 30, "name1")
Rankex.insert(:game, 1001, 50, "name1")   # replaces the previous entry
Rankex.score_by_id(:game, 1001)           # 50
Rankex.position_by_id(:game, 1001)        # 1
Rankex.delete_by_id(:game, 1001)
```

There is no need for the previous score and an id is never left in the ranking twice. It takes more memory and makes insert, update and delete slower.

# Benchmarking

insert/3 for 10000 items: 30ms

After inserting one million records:

 delete/2 for 10000 items: 7ms
 update/4 for 10000 items: 37ms
 position_in/2 for 1000 items: 272ms

Running on Intel(R) Core(TM) i7-8550U CPU @ 1.80GHz and DDR4 2400 MT/s

## Installation

The package is [available in Hex](https://hex.pm/packages/rankex) and can be installed
by adding `rankex` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:rankex, "~> 0.2.0"}
  ]
end
```

Documentation can be found at [https://rankex.hexdocs.pm](https://rankex.hexdocs.pm/).

