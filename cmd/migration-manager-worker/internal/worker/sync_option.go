package worker

// WithFilesystemSync replaces the final file system flush of the post-import pass (unix.Sync by default): a test that
// runs the post-import pass must not flush every file system of its host.
func WithFilesystemSync(flush func()) WorkerOption {
	return func(w *Worker) error {
		w.syncFilesystems = flush
		return nil
	}
}
