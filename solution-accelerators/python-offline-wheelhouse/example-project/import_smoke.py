"""Import every locked package and exercise compiled code paths."""

import importlib.metadata as md

import docopt  # sdist-only on PyPI -> built into a wheel by hydrate
import jsonschema
import networkx
import rpds  # Rust extension pulled in transitively by jsonschema
import simplejson
import simplejson._speedups  # C extension: proves the right platform wheel landed

assert simplejson.dumps({"a": 1}) == '{"a": 1}'
jsonschema.validate({"n": 1}, {"type": "object", "properties": {"n": {"type": "integer"}}})
assert networkx.shortest_path(networkx.path_graph(4), 0, 3) == [0, 1, 2, 3]
assert docopt.docopt("usage: x [--v]", argv=["--v"]) == {"--v": True}
assert rpds.HashTrieMap({"k": 1})["k"] == 1

print({p: md.version(p) for p in ("simplejson", "networkx", "jsonschema", "docopt", "rpds-py")})
