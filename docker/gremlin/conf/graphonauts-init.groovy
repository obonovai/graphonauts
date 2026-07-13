// Bind the default TraversalSource "g" over the empty in-memory TinkerGraph
// declared in the graphs section of gremlin-server.yaml (traversal source: g).
//
// Data load and the 'id' index are performed by `uv run graphonauts load
// gremlin`, NOT here, so a restarted (empty) server and a freshly created
// one are indistinguishable: both come up empty and healthy, and the loader
// is the single place that populates the graph.
def globals = [:]
globals << [g : traversal().withEmbedded(graph)]
