package download

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"slices"

	"github.com/moov-io/base/log"
	"github.com/moov-io/watchman/pkg/download"
	"github.com/moov-io/watchman/pkg/search"
	"github.com/moov-io/watchman/pkg/sources/senzing"
)

func loadSenzingRecords(ctx context.Context, logger log.Logger, config Config, ignoredLists []search.SourceList, responseCh chan preparedList) error {
	params := senzingDownload{
		lists:        config.Senzing,
		config:       config,
		ignoredLists: ignoredLists,
	}
	return prepareSenzingRecords(ctx, logger, params, responseCh)
}

type senzingDownload struct {
	lists        []SenzingList
	config       Config
	ignoredLists []search.SourceList

	downloadOptions []download.Option
}

func prepareSenzingRecords(ctx context.Context, logger log.Logger, params senzingDownload, responseCh chan preparedList) error {
	locations := make(map[string]string)

	for _, loc := range params.lists {
		locations[string(loc.SourceList)] = loc.Location
	}

	dl := download.New(logger, nil, params.downloadOptions...)
	initialDir := initialDataDirectory(params.config)

	files, err := dl.GetFiles(ctx, initialDir, locations)
	if err != nil {
		// Check if every list in this aggregate batch is in the ignored set.
		allIgnored := true
		for _, loc := range params.lists {
			if !slices.Contains(params.ignoredLists, loc.SourceList) {
				allIgnored = false
				break
			}
		}
		if allIgnored && len(params.lists) > 0 {
			logger.Warn().Logf("ignoring download error for senzing lists: %v", err)
			return nil
		}
		return fmt.Errorf("loading senzing files: %v", err)
	}
	defer files.Close()

	for src, contents := range files {
		source := search.SourceList(src)

		rc, hashbuf := hashWriter(contents)

		entities, err := senzing.ReadEntities(rc, source)
		if err != nil {
			if slices.Contains(params.ignoredLists, source) {
				logger.Warn().Logf("ignoring error parsing %s: %v", source, err)
				continue
			}
			return fmt.Errorf("parsing %s failed: %w", source, err)
		}

		if len(entities) == 0 && params.config.ErrorOnEmptyList {
			if slices.Contains(params.ignoredLists, source) {
				logger.Warn().Logf("ignoring empty list for %s", source)
				continue
			}
			return fmt.Errorf("no entities parsed from senzing lists: %#v", source)
		}

		responseCh <- preparedList{
			ListName: source,
			Entities: entities,
			Hash:     calculateHash(hashbuf.Bytes()),
		}
	}

	return nil
}

func calculateHash(input []byte) string {
	h := sha256.Sum256(input)
	return hex.EncodeToString(h[:])
}

func hashWriter(rc io.ReadCloser) (io.Reader, *bytes.Buffer) {
	var buf bytes.Buffer
	r := io.TeeReader(rc, &buf)
	return r, &buf
}
