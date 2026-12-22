// Package sim runs Conductor in a simulated world.
//
// The coordinators, workers and API of a small cluster run as they are, in one
// process, but everything around them is under the simulation's control: the
// clock is virtual, the network between them (and to Postgres) is made up, and
// tasks only pretend to work. A seed decides all of it: how long each message
// takes, which process crashes when, what is cut off from what, what the users
// submit. So a run that breaks a promise can be run again, exactly as it was,
// from its seed.
//
// SQL runs on a real Postgres. Most of what keeps tasks safe is in the queries,
// and a model of Postgres would only test the model. It sees the virtual clock
// too (see postgres.go).
//
//	go test ./test/sim                      # a few seeds
//	go test ./test/sim -seeds 500           # many
//	go test ./test/sim -seed 4217 -v        # one again, with its story
//	go test ./test/sim -seed 4217 -v -keep 3,5   # with only these faults
//
// It needs CONDUCTOR_TEST_DATABASE_URL, a database whose user may create
// others.
package sim
