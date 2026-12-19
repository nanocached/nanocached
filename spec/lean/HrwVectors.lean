module

public import Nanocached.Hrw

open Nanocached.Hrw

def bytes (text : String) : List UInt8 := text.toUTF8.toList

def rosters : List (List String) :=
  [["node-a"],
   ["node-a", "node-b"],
   ["node-a", "node-b", "node-c"],
   ["n1", "n2", "n3", "n4", "n5", "n6"],
   ["node-9", "a", "node-10", "ab", "b"]]

def namespaces : List String := ["", "app", "a-much-longer-namespace"]

public def main : IO Unit := do
  IO.println "# replication\tnamespace\tkey\tmembers\towners"
  for roster in rosters do
    for replicas in [1, 2, 3] do
      for ns in namespaces do
        for i in List.range 8 do
          let key := s!"k{i}"
          let found := owners replicas (roster.map bytes) (bytes ns) (bytes key)
          let names := found.filterMap fun owner => roster.find? (bytes · = owner)
          IO.println s!"{replicas}\t{ns}\t{key}\t{",".intercalate roster}\t{",".intercalate names}"
