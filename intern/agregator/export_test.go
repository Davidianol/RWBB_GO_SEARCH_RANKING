// Этот файл компилируется только во время go test

package aggregator

func (a *Aggregator) ProcessOnce() {
	for {
		select {
		case req := <-a.in:
			a.add(req)
		default:
			a.rebuildSnapshotTop()
			return
		}
	}
}
