package drover

import "github.com/shutthegoatup/drover/internal/sendspec"

func init() {
	sendspec.Prepare = func(msgs any, many bool) ([]sendspec.Message, error) {
		in := msgs.([]Message)
		var batch []prepared
		if many {
			var err error
			if batch, err = prepareMany(in); err != nil {
				return nil, err
			}
		} else {
			m, err := message(in[0])
			if err != nil {
				return nil, err
			}
			batch = []prepared{m}
		}
		out := make([]sendspec.Message, len(batch))
		for i, m := range batch {
			o := m.opts
			out[i] = sendspec.Message{
				Queue: m.queue, Data: m.data, ID: o.id, RunAt: o.runAt, Absolute: o.absolute,
				Delay: o.delay, Priority: o.priority, MaxAttempts: o.maxAttempts, Key: o.key,
				Scope: string(o.scope), Period: o.period, Debounce: o.debounce, Tags: o.tags,
				Group: o.group,
			}
			for _, d := range o.deps {
				out[i].Deps = append(out[i].Deps, sendspec.Dep{ID: d.id, Required: d.required})
			}
		}
		return out, nil
	}
}
