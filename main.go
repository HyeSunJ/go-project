package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/joho/godotenv"
	_ "github.com/lib/pq"
	"github.com/robfig/cron/v3"
)

const targetURL = "https://airkorea.or.kr/web/dustForecast?pMENU_NO=113"

type groupSpec struct {
	code     string // 예: PM10, PM2.5
	base     string // "10007" or "10008"
	orderIDs []string
}

var group10007 = groupSpec{
	code: "PM10",
	base: "10007",
	orderIDs: []string{
		"img_s_0_10007",
		"ims_s_11_10007",
		"img_s_21_10007",
		"img_s_31_10007",
		"img_s_35_10007",
	},
}

var group10008 = groupSpec{
	code: "PM2.5",
	base: "10008",
	orderIDs: []string{
		"img_s_0_10008",
		"ims_s_11_10008",
		"img_s_21_10008",
		"img_s_31_10008",
		"img_s_35_10008",
	},
}

func main() {
	_ = godotenv.Load()

	// timezone & schedule from .env
	tz := getenvDefault("TIMEZONE", "Asia/Seoul")
	loc, err := time.LoadLocation(tz)
	if err != nil {
		log.Fatalf("load timezone %q: %v", tz, err)
	}
	cronSpec := getenvDefault("CRON_SCHEDULE", "0 0 9 * * *")
	runImmediately := strings.EqualFold(getenvDefault("RUN_IMMEDIATELY", "true"), "true")

	// DB DSN: PG_DSN 우선, 없으면 개별 항목 조합
	dsn := os.Getenv("PG_DSN")
	if strings.TrimSpace(dsn) == "" {
		host := getenvDefault("PG_HOST", "localhost")
		port := getenvDefault("PG_PORT", "5432")
		user := getenvDefault("PG_USER", "postgres")
		pass := getenvDefault("PG_PASSWORD", "")
		dbname := getenvDefault("PG_DATABASE", "postgres")

		dsn = fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable",
			urlEscape(user), urlEscape(pass), host, port, dbname)
	}

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		log.Fatalf("db ping: %v", err)
	}

	// scheduler
	c := cron.New(cron.WithLocation(loc), cron.WithSeconds())
	_, err = c.AddFunc(cronSpec, func() {
		if err := runOnce(db, loc); err != nil {
			log.Printf("scheduled run error: %v", err)
		}
	})
	if err != nil {
		log.Fatalf("schedule parse (CRON_SCHEDULE=%q): %v", cronSpec, err)
	}

	log.Printf("airkorea crawler started. TZ=%s, CRON=%s, RUN_IMMEDIATELY=%v", tz, cronSpec, runImmediately)
	if runImmediately {
		if err := runOnce(db, loc); err != nil {
			log.Printf("initial run error: %v", err)
		}
	}
	c.Run()
}

func getenvDefault(key, def string) string {
	val := os.Getenv(key)
	if strings.TrimSpace(val) == "" {
		return def
	}
	return val
}

func urlEscape(s string) string {
	return strings.ReplaceAll(s, " ", "%20")
}

func runOnce(db *sql.DB, loc *time.Location) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	doc, err := fetchDocument(ctx, targetURL)
	if err != nil {
		return fmt.Errorf("fetch: %w", err)
	}

	// 1) ‘예보등급’ 다음 줄 [미세먼지] 문장
	overall := extractOverall(doc)
	if overall == "" {
		log.Println("warn: overall text not found (예보등급 다음 줄 [미세먼지])")
	}

	// 2) 오늘/내일 경북의 미세먼지/PM2.5 등급 추출 → JSON 문자열
	gradeJSON := extractDaejeonGradesJSON(doc)

	// 3) 두 그룹(PM10/PM2.5) 공통 처리
	if err := handleGroup(ctx, db, doc, group10007, loc, overall, gradeJSON); err != nil {
		log.Printf("group10007: %v", err)
	}
	if err := handleGroup(ctx, db, doc, group10008, loc, overall, gradeJSON); err != nil {
		log.Printf("group10008: %v", err)
	}
	return nil
}

func fetchDocument(ctx context.Context, url string) (*goquery.Document, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; airkorea-crawler/1.3)")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	return goquery.NewDocumentFromReader(resp.Body)
}

func handleGroup(ctx context.Context, db *sql.DB, doc *goquery.Document, spec groupSpec, loc *time.Location, overall, gradeJSON string) error {
	srcs := make([]string, 0, 5)
	for _, id := range spec.orderIDs {
		src, ok := findImageSrcWithFallback(doc, id, spec.base)
		if !ok {
			log.Printf("warn: not found id %s (base=%s)", id, spec.base)
			src = ""
		}
		srcs = append(srcs, absoluteIfNeeded(src))
	}

	now := time.Now().In(loc)
	informData := now.Format("2006-01-02")
	dataTime := now.Format("2006-01-02 15:04:05")

	if err := upsertRow(ctx, db, spec.code, informData, dataTime, overall, gradeJSON, srcs); err != nil {
		return fmt.Errorf("upsert: %w", err)
	}
	log.Printf("upserted %s %s", spec.code, informData)
	return nil
}

// ───── “예보등급” 다음 줄 [미세먼지] 문장 추출 ─────
func extractOverall(doc *goquery.Document) string {
	var overall string
	doc.Find("*").EachWithBreak(func(i int, s *goquery.Selection) bool {
		txt := strings.TrimSpace(s.Text())
		if strings.Contains(txt, "예보등급") {
			for sib := s.Next(); sib.Length() > 0; sib = sib.Next() {
				line := strings.TrimSpace(sib.Text())
				if strings.Contains(line, "[미세먼지]") {
					line = strings.Join(strings.Fields(line), " ")
					overall = line
					return false
				}
				if strings.Contains(line, "모델예측") || strings.Contains(line, "원인분석") || strings.Contains(line, "내일") || strings.Contains(line, "모레") {
					break
				}
			}
			return false
		}
		return true
	})
	return overall
}

// ───── 오늘/내일 표에서 “경북” 열의 ‘미세먼지’/‘PM2.5’ 등급을 추출해 JSON 문자열로 반환 ─────
func extractDaejeonGradesJSON(doc *goquery.Document) string {
	type dayGrades struct {
		PM   string `json:"미세먼지,omitempty"` // 종합 미세먼지
		PM25 string `json:"PM2.5,omitempty"`
	}
	result := struct {
		City     string    `json:"city"`
		Today    dayGrades `json:"today"`
		Tomorrow dayGrades `json:"tomorrow"`
	}{City: "경북"}

	// “오늘” 섹션 테이블 파싱
	today := parseSectionTableForCity(doc, "오늘", "경북")
	result.Today.PM = today["미세먼지"]
	result.Today.PM25 = today["PM2.5"]

	// “내일” 섹션 테이블 파싱 (일부 페이지는 ‘내일(○일)’처럼 표시 가능)
	tomorrow := parseSectionTableForCity(doc, "내일", "경북")
	result.Tomorrow.PM = tomorrow["미세먼지"]
	result.Tomorrow.PM25 = tomorrow["PM2.5"]

	b, _ := json.Marshal(result)
	return string(b)
}

// 지정한 섹션 키워드(예: “오늘”, “내일”) 주변의 표에서 targetCity 열 값을 뽑아 map 반환
// 반환 키: "미세먼지", "PM2.5"
func parseSectionTableForCity(doc *goquery.Document, sectionKeyword, targetCity string) map[string]string {
	out := map[string]string{}

	// 1) 섹션 제목 후보를 찾는다 (텍스트에 sectionKeyword 포함)
	candidates := doc.Find("*").FilterFunction(func(i int, s *goquery.Selection) bool {
		t := normalize(s.Text())
		return strings.Contains(t, sectionKeyword)
	})

	// 2) 각 후보의 이후에서 가장 가까운 table을 찾아 파싱
	found := false
	candidates.EachWithBreak(func(i int, s *goquery.Selection) bool {
		// sibs 순회하며 첫 table
		for sib := s.Next(); sib.Length() > 0; sib = sib.Next() {
			if goquery.NodeName(sib) == "table" {
				parseGradesFromTable(sib, targetCity, out)
				found = true
				return false
			}
			// 섹션이 바뀌면 중단
			txt := normalize(sib.Text())
			if strings.Contains(txt, "모레") || strings.Contains(txt, "원인분석") || strings.Contains(txt, "모델예측") {
				break
			}
		}
		return !found
	})

	// 백업: 페이지 구조가 조금 다르면 문서 내 모든 table을 훑어 추정
	if !found {
		doc.Find("table").Each(func(i int, tbl *goquery.Selection) {
			parseGradesFromTable(tbl, targetCity, out)
		})
	}

	return out
}

// 표에서 헤더 행으로 도시 열 인덱스를 찾아, 행 라벨(미세먼지/PM-2.5 등)의 해당 셀 값을 out에 채운다.
func parseGradesFromTable(tbl *goquery.Selection, targetCity string, out map[string]string) {
	// 헤더(열 제목) 파악
	colIndex := -1
	tbl.Find("tr").Each(func(i int, tr *goquery.Selection) {
		// 헤더 탐색
		if tr.Find("th").Length() > 0 && colIndex == -1 {
			tr.Find("th").Each(func(j int, th *goquery.Selection) {
				name := normalize(th.Text())
				if name == targetCity {
					colIndex = j // 첫 th가 row header면 실제 데이터 열이 j (행 제목 포함 구조도 같이 처리)
				}
			})
		}
	})

	if colIndex == -1 {
		return
	}

	// 데이터 행 파싱
	tbl.Find("tr").Each(func(i int, tr *goquery.Selection) {
		cells := tr.ChildrenFiltered("td,th")
		if cells.Length() == 0 {
			return
		}

		rowLabel := normalize(cells.First().Text())
		label := standardizeRowLabel(rowLabel)
		if label == "" {
			return
		}

		// 데이터 셀 인덱스: 표마다 첫 열이 행 제목(th)일 수 있어 보정
		// cells: [행제목(th|td), 서울(td), 인천(td), ..., 경북(td), ...]
		// -> 경북이 colIndex 위치라고 가정
		if colIndex < cells.Length() {
			val := normalize(cells.Eq(colIndex).Text())
			if val != "" {
				// 이미 값이 있으면 덮어쓰지 않음 (먼저 발견한 표를 우선)
				if _, exists := out[label]; !exists {
					out[label] = val
				}
			}
		}
	})
}

func normalize(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}

func standardizeRowLabel(s string) string {
	s = strings.ReplaceAll(s, "PM-2.5", "PM2.5")
	s = strings.ReplaceAll(s, "PM-10", "PM10") // 사용하진 않지만 혹시 대비
	switch {
	case strings.Contains(s, "미세먼지"):
		return "미세먼지"
	case strings.Contains(s, "PM2.5"):
		return "PM2.5"
	default:
		return ""
	}
}

// ───── 이미지 ID 보정/추출 보조 ─────
func findImageSrcWithFallback(doc *goquery.Document, id string, base string) (string, bool) {
	tryIDs := []string{id}

	if strings.HasPrefix(id, "img_") {
		tryIDs = append(tryIDs, "ims_"+strings.TrimPrefix(id, "img_"))
	}
	if strings.HasPrefix(id, "ims_") {
		tryIDs = append(tryIDs, "img_"+strings.TrimPrefix(id, "ims_"))
	}

	if strings.HasSuffix(id, "_1007") && base == "10007" {
		tryIDs = append(tryIDs, strings.TrimSuffix(id, "_1007")+"_10007")
	}
	if strings.HasSuffix(id, "_1008") && base == "10008" {
		tryIDs = append(tryIDs, strings.TrimSuffix(id, "_1008")+"_10008")
	}

	if strings.Contains(id, "10007") || strings.Contains(id, "10008") {
		alt := strings.ReplaceAll(id, "10007", base)
		alt = strings.ReplaceAll(alt, "10008", base)
		if alt != id {
			tryIDs = append(tryIDs, alt)
		}
	}

	uniq := make([]string, 0, len(tryIDs))
	seen := map[string]bool{}
	for _, t := range tryIDs {
		if !seen[t] {
			seen[t] = true
			uniq = append(uniq, t)
		}
	}

	for _, t := range uniq {
		if sel := doc.Find(fmt.Sprintf("#%s", t)); sel.Length() > 0 {
			if s, ok := sel.Attr("src"); ok {
				return s, true
			}
		}
	}
	return "", false
}

func absoluteIfNeeded(src string) string {
	if src == "" {
		return src
	}
	if strings.HasPrefix(src, "http://") || strings.HasPrefix(src, "https://") {
		return src
	}
	if strings.HasPrefix(src, "/") {
		return "https://airkorea.or.kr" + src
	}
	return "https://airkorea.or.kr/" + src
}

func upsertRow(ctx context.Context, db *sql.DB, informCode, informData, dataTime, overall, gradeJSON string, srcs []string) error {
	if len(srcs) < 5 {
		return errors.New("need 5 image urls")
	}

	q := `
INSERT INTO dist.observatory_predict
  (inform_code, inform_cause, inform_overal, inform_data, inform_grade, data_time,
   imageurl1, imageurl2, imageurl3, imageurl4, imageurl5)
VALUES
  ($1, NULL, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (inform_code, inform_data, data_time) DO UPDATE SET
  inform_overal = EXCLUDED.inform_overal,
  inform_grade  = EXCLUDED.inform_grade,
  imageurl1 = EXCLUDED.imageurl1,
  imageurl2 = EXCLUDED.imageurl2,
  imageurl3 = EXCLUDED.imageurl3,
  imageurl4 = EXCLUDED.imageurl4,
  imageurl5 = EXCLUDED.imageurl5;
`
	_, err := db.ExecContext(ctx, q,
		informCode, nullable(overall), informData, gradeJSON, dataTime,
		nullable(srcs[0]), nullable(srcs[1]), nullable(srcs[2]), nullable(srcs[3]), nullable(srcs[4]),
	)
	return err
}

func nullable(s string) interface{} {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return s
}
