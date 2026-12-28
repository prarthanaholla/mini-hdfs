"""Datanode #0 (Node 3, Storage Node A).

Listens on its own port (see config.py) and keeps its chunks in data/datanode0.
How a Datanode stores, serves, and checks chunks is in datanode.py.
"""

from datanode import main

if __name__ == "__main__":
    main("datanode0")
