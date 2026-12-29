package locate

import (
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/snapshot"
)

type SourceSelection struct {
	SourceViews []*snapshot.SourceView
	Snapshot    *snapshot.Snapshot
	Subpath     string
}

const allSources = -1

func ParseSnapshotSource(prefix string) (string, int, error) {
	tmp := strings.SplitN(prefix, "@", 2)
	if len(tmp) != 2 {
		return prefix, allSources, nil
	}
	sourceIdx, err := strconv.Atoi(tmp[1])
	if err != nil || sourceIdx < 0 {
		return "", 0, fmt.Errorf("passed source is invalid: %s", tmp[1])
	}
	return tmp[0], sourceIdx, nil
}

func LocateSourceIndexes(prefix string, repo *repository.Repository, snapshotId string) ([]string, error) {
	smac, err := LocateSnapshotByPrefix(repo, snapshotId)
	if err != nil {
		return nil, err
	}
	snap, err := snapshot.Load(repo, smac)
	if err != nil {
		return nil, err
	}
	defer snap.Close()
	var indexes []string
	for _, sv := range snap.SourceViews() {
		svIndex := fmt.Sprintf("%d", sv.Index())
		if strings.HasPrefix(svIndex, prefix) {
			indexes = append(indexes, svIndex)
		}
	}
	return indexes, nil
}

func OpenSourceByPath(repo *repository.Repository, snapshotPath string) (SourceSelection, error) {
	prefix, pathname := ParseSnapshotPath(snapshotPath)
	prefix, sourceIdx, err := ParseSnapshotSource(prefix)
	if err != nil {
		return SourceSelection{}, err
	}

	snapshotID, err := LocateSnapshotByPrefix(repo, prefix)
	if err != nil {
		return SourceSelection{}, err
	}

	snap, err := snapshot.Load(repo, snapshotID)
	if err != nil {
		return SourceSelection{}, err
	}

	if sourceIdx != allSources && !(sourceIdx >= 0 && sourceIdx < len(snap.Header.Sources)) {
		snap.Close()
		return SourceSelection{}, fmt.Errorf("snapshot %x has no source %d", snapshotID, sourceIdx)
	}
	var sources []*snapshot.SourceView
	if sourceIdx == allSources {
		sources = snap.SourceViews()
	} else {
		sources = []*snapshot.SourceView{snap.SourceViews()[sourceIdx]}
	}

	if pathname != "" && len(sources) > 1 {
		snap.Close()
		return SourceSelection{}, fmt.Errorf("passing a path (%s) only works on a single source", pathname)
	}

	var root string
	if len(sources) == 1 {
		if strings.HasPrefix(pathname, "/") {
			root = path.Clean(pathname)
		} else {
			root = path.Clean(path.Join(snap.Header.GetSource(max(0, sourceIdx)).Importer.Directory, pathname))
		}
	}

	return SourceSelection{SourceViews: sources, Snapshot: snap, Subpath: root}, nil
}
