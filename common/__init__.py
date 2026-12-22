"""Code shared by the application-layer services.

The coordinator and storage nodes are written in Go (cmd/ and internal/) and
share no code with this package: services reach them only over HTTP, through
common.storage.
"""
