package scheduler

// dinic is a small max-flow implementation (Dinic's algorithm) on integer
// capacities. All networks built by this package are tiny (at most a few
// hundred nodes), so adjacency lists with reverse edges are sufficient.
type dinic struct {
	n     int
	graph [][]edge
	level []int
	ptr   []int
}

type edge struct {
	to, rev int
	cap     int64
}

func newDinic(n int) *dinic {
	return &dinic{n: n, graph: make([][]edge, n), level: make([]int, n), ptr: make([]int, n)}
}

// addEdge inserts a forward edge and its zero-capacity reverse edge and
// returns (from, index) of the forward edge so callers can later read the
// carried flow as originalCap - graph[from][index].cap.
func (d *dinic) addEdge(from, to int, cap int64) (int, int) {
	idx := len(d.graph[from])
	d.graph[from] = append(d.graph[from], edge{to: to, rev: len(d.graph[to]), cap: cap})
	d.graph[to] = append(d.graph[to], edge{to: from, rev: idx, cap: 0})
	return from, idx
}

func (d *dinic) bfs(s, t int) bool {
	for i := range d.level {
		d.level[i] = -1
	}
	d.level[s] = 0
	queue := []int{s}
	for len(queue) > 0 {
		v := queue[0]
		queue = queue[1:]
		for _, e := range d.graph[v] {
			if e.cap > 0 && d.level[e.to] == -1 {
				d.level[e.to] = d.level[v] + 1
				queue = append(queue, e.to)
			}
		}
	}
	return d.level[t] != -1
}

func (d *dinic) dfs(v, t int, pushed int64) int64 {
	if v == t || pushed == 0 {
		return pushed
	}
	for ; d.ptr[v] < len(d.graph[v]); d.ptr[v]++ {
		e := &d.graph[v][d.ptr[v]]
		if e.cap > 0 && d.level[e.to] == d.level[v]+1 {
			tr := d.dfs(e.to, t, min(pushed, e.cap))
			if tr > 0 {
				e.cap -= tr
				d.graph[e.to][e.rev].cap += tr
				return tr
			}
		}
	}
	return 0
}

func (d *dinic) maxFlow(s, t int) int64 {
	var flow int64
	for d.bfs(s, t) {
		for i := range d.ptr {
			d.ptr[i] = 0
		}
		for {
			pushed := d.dfs(s, t, 1<<62)
			if pushed == 0 {
				break
			}
			flow += pushed
		}
	}
	return flow
}
