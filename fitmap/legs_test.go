package fitmap

import (
	"bytes"
	"testing"
	"time"

	"github.com/muktihari/fit/profile/filedef"
	"github.com/muktihari/fit/profile/mesgdef"
	"github.com/muktihari/fit/profile/typedef"

	cairnv1 "github.com/opencairn-org/cairn-provider-sdk-go/proto/cairn/v1"
)

// triathlonFIT is a multisport file as a watch writes it: five sessions
// (swim, transition, ride, transition, run), one lap each but two for the
// ride, and a record every 10 s. The sessions are stored out of order.
func triathlonFIT() *filedef.Activity {
	a := filedef.NewActivity()
	a.FileId = *mesgdef.NewFileId(nil).SetType(typedef.FileActivity).SetManufacturer(typedef.ManufacturerGarmin).
		SetProduct(3121).SetSerialNumber(123456).SetTimeCreated(t0)
	legs := []struct {
		sport typedef.Sport
		sub   typedef.SubSport
		from  int // seconds after t0
		secs  int
		laps  int
	}{
		{typedef.SportSwimming, typedef.SubSportOpenWater, 0, 600, 1},
		{typedef.SportTransition, typedef.SubSportGeneric, 600, 60, 1},
		{typedef.SportCycling, typedef.SubSportRoad, 660, 1200, 2},
		{typedef.SportTransition, typedef.SubSportGeneric, 1860, 40, 1},
		{typedef.SportRunning, typedef.SubSportStreet, 1900, 600, 1},
	}
	for _, l := range legs {
		start := t0.Add(time.Duration(l.from) * time.Second)
		a.Sessions = append(a.Sessions, mesgdef.NewSession(nil).SetStartTime(start).SetTimestamp(start.Add(time.Duration(l.secs)*time.Second)).
			SetSport(l.sport).SetSubSport(l.sub).SetTotalElapsedTime(uint32(l.secs*1000)).SetTotalTimerTime(uint32(l.secs*1000)). //nolint:gosec // G115: small fixture values
			SetTotalDistance(uint32(l.secs*3_00)))                                                                                //nolint:gosec // G115: small fixture values
		for i := range l.laps {
			lapSecs := l.secs / l.laps
			lapStart := start.Add(time.Duration(i*lapSecs) * time.Second)
			a.Laps = append(a.Laps, mesgdef.NewLap(nil).SetStartTime(lapStart).SetTimestamp(lapStart.Add(time.Duration(lapSecs)*time.Second)).
				SetTotalElapsedTime(uint32(lapSecs*1000)).SetTotalDistance(uint32(lapSecs*3_00))) //nolint:gosec // G115: small fixture values
		}
		for s := 0; s < l.secs; s += 10 {
			at := l.from + s
			a.Records = append(a.Records, mesgdef.NewRecord(nil).SetTimestamp(t0.Add(time.Duration(at)*time.Second)).
				SetDistance(uint32(at*3_00)).SetHeartRate(uint8(120+at/100))) //nolint:gosec // G115: small fixture values
		}
	}
	a.Sessions[0], a.Sessions[4] = a.Sessions[4], a.Sessions[0]
	return a
}

func TestFromFITLegs(t *testing.T) {
	raw := encodeFIT(t, triathlonFIT())
	legs, err := FromFITLegs(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		typ     cairnv1.ActivityType
		from    int
		secs    int
		laps    int
		samples int
	}{
		{cairnv1.ActivityType_ACTIVITY_TYPE_SWIM, 0, 600, 1, 60},
		{cairnv1.ActivityType_ACTIVITY_TYPE_TRANSITION, 600, 60, 1, 6},
		{cairnv1.ActivityType_ACTIVITY_TYPE_RIDE, 660, 1200, 2, 120},
		{cairnv1.ActivityType_ACTIVITY_TYPE_TRANSITION, 1860, 40, 1, 4},
		{cairnv1.ActivityType_ACTIVITY_TYPE_RUN, 1900, 600, 1, 60},
	}
	if len(legs) != len(want) {
		t.Fatalf("%d legs, want %d", len(legs), len(want))
	}
	group := legs[0].Activity.Payload.GetMultisportGroup()
	if group == "" {
		t.Fatal("no multisport group")
	}
	for i, w := range want {
		p := legs[i].Activity.Payload
		if p.GetType() != w.typ || !p.GetStartTime().AsTime().Equal(t0.Add(time.Duration(w.from)*time.Second)) ||
			p.GetElapsedDuration().AsDuration() != time.Duration(w.secs)*time.Second {
			t.Errorf("leg %d: %v at %v for %v", i+1, p.GetType(), p.GetStartTime().AsTime(), p.GetElapsedDuration().AsDuration())
		}
		if p.GetMultisportGroup() != group || int(p.GetMultisportLegIndex()) != i+1 || p.GetMultisportLegCount() != 5 {
			t.Errorf("leg %d: group %q, numbered %d of %d", i+1, p.GetMultisportGroup(), p.GetMultisportLegIndex(), p.GetMultisportLegCount())
		}
		if len(p.GetLaps()) != w.laps || legs[i].Info.Samples != w.samples || legs[i].Info.Sessions != 5 {
			t.Errorf("leg %d: %d laps, %d samples, %d sessions", i+1, len(p.GetLaps()), legs[i].Info.Samples, legs[i].Info.Sessions)
		}
		// Every leg's stream starts at its own start.
		if ts := legs[i].Activity.Stream.GetTimeS(); len(ts) == 0 || ts[0] != 0 {
			t.Errorf("leg %d: stream starts at %v", i+1, ts)
		}
	}
	if d := legs[0].Activity.Payload.GetDiscipline(); d != cairnv1.Discipline_DISCIPLINE_SWIM_OPEN_WATER {
		t.Errorf("swim discipline %v", d)
	}

	// The same file through FromFIT stays one activity with everything in it.
	whole, err := FromFIT(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if whole.Info.Samples != 250 || len(whole.Activity.Payload.GetLaps()) != 6 || whole.Activity.Payload.GetMultisportGroup() != "" {
		t.Errorf("FromFIT: %d samples, %d laps, group %q", whole.Info.Samples, len(whole.Activity.Payload.GetLaps()), whole.Activity.Payload.GetMultisportGroup())
	}
}

// A single-sport file is one leg without multisport fields.
func TestFromFITLegsSingleSport(t *testing.T) {
	legs, err := FromFITLegs(bytes.NewReader(encodeFIT(t, rideFIT())))
	if err != nil {
		t.Fatal(err)
	}
	if len(legs) != 1 {
		t.Fatalf("%d legs, want 1", len(legs))
	}
	p := legs[0].Activity.Payload
	if p.GetMultisportGroup() != "" || p.GetMultisportLegIndex() != 0 || p.GetMultisportLegCount() != 0 {
		t.Errorf("multisport fields on a single-sport file: %v", p)
	}
	if _, err := FromFITLegs(bytes.NewReader([]byte("not a fit file"))); err == nil {
		t.Error("garbage decoded")
	}
}
