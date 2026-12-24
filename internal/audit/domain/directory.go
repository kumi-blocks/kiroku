package domain

import "time"

// DirectoryName is the name the identity provider gave an actor at an instant (ADR 27). Build it with BuildDirectoryName.
type DirectoryName struct {
	ActorID string
	Label   string
	At      time.Time
}

func BuildDirectoryName(actorID, label string, at time.Time) DirectoryName {
	return DirectoryName{ActorID: CleanActorID(actorID), Label: cleanLabel(label), At: TruncateTime(at)}
}
