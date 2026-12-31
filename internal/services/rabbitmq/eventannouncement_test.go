package rabbitmq

import "testing"

func TestCommunityEventAnnouncementCopy(t *testing.T) {
	for _, scenario := range []struct {
		name      string
		community bool
		details   string
	}{
		{"personally hosted", false, "Maya Santos is hosting in Weekend Riders."},
		{"community hosted", true, "Hosted by Weekend Riders."},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			title, details := communityEventAnnouncementCopy("Sunday coffee ride", "Maya Santos", "Weekend Riders", scenario.community)
			if title != "Sunday coffee ride" || details != scenario.details {
				t.Fatalf("unexpected notification: %q / %q", title, details)
			}
		})
	}
}
