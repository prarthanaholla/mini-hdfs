"""Datanode #1 (Node 4, Storage Node B).

Listens on its own port (see config.py) and keeps its chunks in data/datanode1.
How a Datanode stores, serves, and checks chunks is in datanode.py.
"""

from datanode import main

if __name__ == "__main__":
    main("datanode1")
