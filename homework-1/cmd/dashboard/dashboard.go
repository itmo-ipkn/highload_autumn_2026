package main

import "fmt"

const datasourceUID = "prometheus"

type endpoint struct {
	Method string `json:"method"`
	Path   string `json:"path"`
}

type object = map[string]any

func buildDashboard(endpoints []endpoint) object {
	var panels []object
	for i, e := range endpoints {
		y := i * 9
		filter := fmt.Sprintf(`datacenter=~"$datacenter",pod=~"$pod",method=%q,path=%q`, e.Method, e.Path)

		panels = append(panels,
			object{
				"id":      i*4 + 1,
				"type":    "row",
				"title":   e.Method + " " + e.Path,
				"gridPos": object{"x": 0, "y": y, "w": 24, "h": 1},
			},
			timeseries(i*4+2, "Latency", "s", 0, y+1,
				quantile(0.5, filter), quantile(0.95, filter), quantile(0.99, filter)),
			timeseries(i*4+3, "RPS", "reqps", 8, y+1, object{
				"refId":        "RPS",
				"expr":         fmt.Sprintf(`sum(rate(http_requests_total{%s}[$__rate_interval]))`, filter),
				"legendFormat": "rps",
			}),
			timeseries(i*4+4, "Errors", "reqps", 16, y+1, object{
				"refId":        "Errors",
				"expr":         fmt.Sprintf(`sum by (code) (rate(http_requests_total{%s,code=~"4..|5.."}[$__rate_interval]))`, filter),
				"legendFormat": "{{code}}",
			}),
		)
	}

	return object{
		"uid":           "items-service",
		"title":         "Items service",
		"editable":      false,
		"schemaVersion": 41,
		"refresh":       "5s",
		"time":          object{"from": "now-15m", "to": "now"},
		"templating": object{"list": []object{
			variable("datacenter", "Datacenter", `label_values(http_request_duration_seconds_count, datacenter)`),
			variable("pod", "Pod", `label_values(http_request_duration_seconds_count{datacenter=~"$datacenter"}, pod)`),
		}},
		"panels": panels,
	}
}

func datasource() object {
	return object{"type": "prometheus", "uid": datasourceUID}
}

func quantile(q float64, filter string) object {
	name := fmt.Sprintf("p%.0f", q*100)
	return object{
		"refId":        name,
		"expr":         fmt.Sprintf(`histogram_quantile(%g, sum by (le) (rate(http_request_duration_seconds_bucket{%s}[$__rate_interval])))`, q, filter),
		"legendFormat": name,
	}
}

func timeseries(id int, title, unit string, x, y int, targets ...object) object {
	return object{
		"id":         id,
		"type":       "timeseries",
		"title":      title,
		"datasource": datasource(),
		"gridPos":    object{"x": x, "y": y, "w": 8, "h": 8},
		"fieldConfig": object{
			"defaults":  object{"unit": unit, "min": 0},
			"overrides": []object{},
		},
		"options": object{"tooltip": object{"mode": "multi"}},
		"targets": targets,
	}
}

func variable(name, label, query string) object {
	return object{
		"name":       name,
		"label":      label,
		"type":       "query",
		"datasource": datasource(),
		"query":      object{"query": query, "refId": name},
		"refresh":    2,
		"sort":       1,
		"multi":      true,
		"includeAll": true,
		"allValue":   ".*",
		"current":    object{"text": []string{"All"}, "value": []string{"$__all"}},
	}
}
