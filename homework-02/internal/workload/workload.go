package workload

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/Fadet/highload-hw2/internal/envcfg"
)

const MaxUsersPerProducer = 9999

var runIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)

type Spec struct {
	RunID            string
	Producers        int
	UsersPerProducer int
	EventsPerUser    int64
}

func SpecFromEnv(r *envcfg.Reader) Spec {
	s := Spec{
		RunID:            r.String("RUN_ID", ""),
		Producers:        r.Int("PRODUCERS", 3),
		UsersPerProducer: r.Int("USERS_PER_PRODUCER", 10),
		EventsPerUser:    int64(r.Int("EVENTS_PER_USER", 300)),
	}
	r.Add(s.Validate())
	return s
}

func (s Spec) Validate() error {
	var errs []error
	if !runIDPattern.MatchString(s.RunID) {
		errs = append(errs, fmt.Errorf("RUN_ID: required, must match %s, got %q", runIDPattern, s.RunID))
	}
	if s.Producers < 1 {
		errs = append(errs, fmt.Errorf("PRODUCERS: must be >= 1, got %d", s.Producers))
	}
	if s.UsersPerProducer < 1 || s.UsersPerProducer > MaxUsersPerProducer {
		errs = append(errs, fmt.Errorf("USERS_PER_PRODUCER: must be in 1..%d, got %d", MaxUsersPerProducer, s.UsersPerProducer))
	}
	if s.EventsPerUser < 1 {
		errs = append(errs, fmt.Errorf("EVENTS_PER_USER: must be >= 1, got %d", s.EventsPerUser))
	}
	return errors.Join(errs...)
}

func (s Spec) UserID(p, k int) string {
	return fmt.Sprintf("%s-p%d-u%04d", s.RunID, p, k)
}

func (s Spec) Users(p int) []string {
	users := make([]string, s.UsersPerProducer)
	for k := range users {
		users[k] = s.UserID(p, k+1)
	}
	return users
}

func (s Spec) AllUsers() []string {
	all := make([]string, 0, s.Producers*s.UsersPerProducer)
	for p := 1; p <= s.Producers; p++ {
		all = append(all, s.Users(p)...)
	}
	return all
}

func (s Spec) TotalEvents() int64 {
	return int64(s.Producers) * int64(s.UsersPerProducer) * s.EventsPerUser
}
