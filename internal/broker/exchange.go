package broker

type Exchange interface {
	Route(routingKey string) []string
}

type DirectExchange struct {
	bindings map[string][]string
}

type FanoutExchange struct {
	queues []string
}

func (d *DirectExchange) Route(routingKey string) []string {
	queues, exists := d.bindings[routingKey]
	if !exists {
		return nil
	}
	return queues
}

func (f *FanoutExchange) Route(routingKey string) []string {
	return f.queues
}

func (d *DirectExchange) Bind(queueName string, routingKey string) {
	if d.bindings == nil {
		d.bindings = make(map[string][]string)
	}
	for _, q := range d.bindings[routingKey] {
		if q == queueName {
			return
		}
	}
	d.bindings[routingKey] = append(d.bindings[routingKey], queueName)
}

func (d *FanoutExchange) Bind(queueName string) {
	d.queues = append(d.queues, queueName)
}
