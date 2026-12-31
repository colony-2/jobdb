package postgres_test

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

func interludeTestAnchor(ordinal int64) *int64 { return &ordinal }

func appendInterludeForTest(ctx context.Context, runtime jobdb.ChapterAppender, request jobdb.AppendInterludeRequest) (jobdb.Interlude, error) {
	if request.Anchor == nil {
		request.Anchor = interludeTestAnchor(0)
	}
	result, err := runtime.AppendChapter(ctx, jobdb.AppendChapterRequest{Kind: jobdb.ChapterInterlude, Interlude: &request})
	if err != nil {
		return jobdb.Interlude{}, err
	}
	return *result.Interlude, nil
}
