package model

type StatsFilter struct {
	UserID  string
	GroupBy string // "action" or "day"
}

type StatsEntry struct {
	Key   string `json:"key"`
	Count int    `json:"count"`
}

type StatsResponse struct {
	GroupBy string       `json:"group_by"`
	Data    []StatsEntry `json:"data"`
}

type StatsCacheEntry struct {
	UserID      string
	Action      string
	Count       int
	WindowStart string
	WindowEnd   string
}

type RebuildStatsResult struct {
	From           string `json:"from"`
	To             string `json:"to"`
	MessagesRead   int    `json:"messages_read"`
	AggregatedRows int    `json:"aggregated_rows"`
}
