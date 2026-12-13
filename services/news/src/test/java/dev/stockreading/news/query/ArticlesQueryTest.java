package dev.stockreading.news.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import dev.stockreading.news.event.ArticlesPayload;
import dev.stockreading.news.etfmap.EtfStockMembers;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class ArticlesQueryTest {

    private static final String JOB_ID = "5c2e8a41-7d3f-4b6a-a1c9-0e4f2b8d6a13";
    private static final String CORRELATION_ID = "collect-2026-10-20T16:00:30+09:00";
    private static final OffsetDateTime SINCE = OffsetDateTime.parse("2026-10-19T16:00:31+09:00");
    private static final OffsetDateTime UNTIL = OffsetDateTime.parse("2026-10-20T16:10:31+09:00");
    private static final OffsetDateTime NEWEST = OffsetDateTime.parse("2026-10-20T16:02:00+09:00");

    private final ObjectMapper mapper = JsonMapper.builder().build();
    private ArticleQueryRepository repository;
    private EtfStockMembers holdings;
    private ArticlesQuery listener;
    private ArticlesPayload last;

    @BeforeEach
    void setUp() {
        repository = mock(ArticleQueryRepository.class);
        holdings = mock(EtfStockMembers.class);
        listener = new ArticlesQuery(repository, mapper, holdings);
    }

    // 요청 샘플(옛 요청 이벤트)의 payload 가 내부 조회 API 의 요청 본문이다.
    private void answer(String request) {
        last = listener.answer(mapper.treeToValue(mapper.readTree(request).get("payload"), ArticlesRequest.class));
    }

    /** 마지막 답이 요청의 식별자를 되돌려주고 잘림 표시가 기대대로인지 보고 기사 목록을 돌려준다. */
    private List<ArticlesPayload.Article> published(boolean truncated) {
        assertThat(last.jobId()).isEqualTo(JOB_ID);
        assertThat(last.seq()).isEqualTo(1);
        assertThat(last.symbol()).isEqualTo("TEST01");
        assertThat(last.truncated()).isEqualTo(truncated);
        return last.articles();
    }

    private static List<ArticleQueryRepository.StoredArticle> rows(int count, String summary) {
        return IntStream.range(0, count)
                .mapToObj(i -> new ArticleQueryRepository.StoredArticle(
                        String.format("%064d", i), "제목 " + i, summary, "news.example.com",
                        "https://news.example.com/articles/" + i, NEWEST.minusMinutes(i), i == 1))
                .toList();
    }

    @Test
    void writesUtcPublishedAtAsKstWithSeconds() throws IOException {
        OffsetDateTime utc = OffsetDateTime.parse("2026-10-20T07:02:00Z");
        when(repository.findByRange(eq("TEST01"), any(), eq(SINCE), eq(UNTIL), anyInt()))
                .thenReturn(List.of(new ArticleQueryRepository.StoredArticle(
                        String.format("%064d", 0), "제목", "요약", "news.example.com",
                        "https://news.example.com/articles/0", utc, false)));

        answer(ContractSchemas.sample("news.articles.requested.sample.json"));

        List<ArticlesPayload.Article> articles = published(false);
        assertThat(articles.get(0).publishedAt()).isEqualTo("2026-10-20T16:02:00+09:00");
    }

    @Test
    void marksOnlyMarketWideTaggedRowsWithoutChangingListOrOrder() throws IOException {
        when(repository.findByRange(eq("TEST01"), any(), eq(SINCE), eq(UNTIL), anyInt())).thenReturn(rows(3, "요약"));

        answer(ContractSchemas.sample("news.articles.requested.sample.json"));

        List<ArticlesPayload.Article> articles = published(false);
        assertThat(articles).extracting(ArticlesPayload.Article::marketWide).containsExactly(false, true, false);
        assertThat(articles).extracting(ArticlesPayload.Article::articleId)
                .containsExactly(String.format("%064d", 0), String.format("%064d", 1), String.format("%064d", 2));
    }

    @Test
    void respondsWithEveryRowInTheRequestedRangeNewestFirstAndEchoesTheIdentifiers() throws IOException {
        when(repository.findByRange(eq("TEST01"), any(), eq(SINCE), eq(UNTIL), anyInt())).thenReturn(rows(3, "요약"));

        answer(ContractSchemas.sample("news.articles.requested.sample.json"));

        List<ArticlesPayload.Article> articles = published(false);
        assertThat(articles).hasSize(3);
        // articleId는 저장된 article_key 그대로, 발행 시각은 RFC 3339 형식이다.
        assertThat(articles.get(0).articleId()).isEqualTo(String.format("%064d", 0));
        assertThat(articles.get(0).publishedAt()).isEqualTo("2026-10-20T16:02:00+09:00");
    }

    private static ArticleQueryRepository.StoredArticle row(String key, boolean marketWide) {
        return new ArticleQueryRepository.StoredArticle(
                String.format("%64s", key).replace(' ', '0'), "제목 " + key, "요약", "news.example.com",
                "https://news.example.com/articles/" + key, NEWEST, marketWide);
    }

    private String marketWideRequest(int maxArticles, int marketWideMaxArticles) throws IOException {
        return ContractSchemas.sample("news.articles.requested.sample.json")
                .replace("\"maxArticles\": 300", "\"maxArticles\": " + maxArticles
                        + ", \"marketWideMaxArticles\": " + marketWideMaxArticles);
    }

    @Test
    void withMarketWideMaxArticlesStockArticlesFillMaxArticlesThenMarketWideArticlesFollowUpToTheirCount() throws IOException {
        // 시장 전체 기사가 아무리 많아도 종목 기사는 maxArticles(2)까지 남고, 시장 전체 기사는 건수(2)까지만 뒤에 붙는다.
        when(repository.findStockArticles(eq("TEST01"), any(), eq(SINCE), eq(UNTIL), eq(3)))
                .thenReturn(List.of(row("a", false), row("b", true)));
        when(repository.findMarketWideOnly(eq("TEST01"), any(), eq(SINCE), eq(UNTIL), eq(3)))
                .thenReturn(List.of(row("c", true), row("d", true), row("e", true)));

        answer(marketWideRequest(2, 2));

        List<ArticlesPayload.Article> articles = published(true);
        assertThat(articles).extracting(ArticlesPayload.Article::title).containsExactly("제목 a", "제목 b", "제목 c", "제목 d");
        // 종목과 시장 전체 태그를 함께 가진 기사(b)는 종목 기사 자리에 있으면서 표시가 true 다.
        assertThat(articles).extracting(ArticlesPayload.Article::marketWide).containsExactly(false, true, true, true);
        verify(repository, never()).findByRange(anyString(), any(), any(), any(), anyInt());
    }

    @Test
    void marketWideCutAloneMarksTruncatedAndNeitherCutLeavesItFalse() throws IOException {
        when(repository.findStockArticles(anyString(), any(), any(), any(), anyInt())).thenReturn(List.of(row("a", false)));
        when(repository.findMarketWideOnly(anyString(), any(), any(), any(), eq(2)))
                .thenReturn(List.of(row("c", true), row("d", true)));
        when(repository.findMarketWideOnly(anyString(), any(), any(), any(), eq(3)))
                .thenReturn(List.of(row("c", true), row("d", true)));

        answer(marketWideRequest(5, 1));
        assertThat(published(true)).hasSize(2);

        answer(marketWideRequest(5, 2));
        assertThat(published(false)).hasSize(3);
    }

    @Test
    void stockCutAloneMarksTruncatedWhenMarketWideFitsItsCount() throws IOException {
        when(repository.findStockArticles(anyString(), any(), any(), any(), eq(2)))
                .thenReturn(List.of(row("a", false), row("b", false)));
        when(repository.findMarketWideOnly(anyString(), any(), any(), any(), anyInt())).thenReturn(List.of(row("c", true)));

        answer(marketWideRequest(1, 5));

        assertThat(published(true)).extracting(ArticlesPayload.Article::title).containsExactly("제목 a", "제목 c");
    }

    @Test
    void zeroMarketWideCountSkipsTheMarketWideQuery() throws IOException {
        when(repository.findStockArticles(anyString(), any(), any(), any(), anyInt())).thenReturn(List.of(row("a", false)));

        answer(marketWideRequest(5, 0));

        assertThat(published(false)).hasSize(1);
        verify(repository, never()).findMarketWideOnly(anyString(), any(), any(), any(), anyInt());
    }

    @Test
    void withoutMarketWideMaxArticlesTheOldMixedQueryIsUsedUnchanged() throws IOException {
        when(repository.findByRange(eq("TEST01"), any(), eq(SINCE), eq(UNTIL), anyInt())).thenReturn(rows(3, "요약"));

        answer(ContractSchemas.sample("news.articles.requested.sample.json"));

        published(false);
        verify(repository, never()).findStockArticles(anyString(), any(), any(), any(), anyInt());
        verify(repository, never()).findMarketWideOnly(anyString(), any(), any(), any(), anyInt());
    }

    @Test
    void zeroRowsIsStillAnswered() throws IOException {
        when(repository.findByRange(anyString(), any(), any(), any(), anyInt())).thenReturn(List.of());

        answer(ContractSchemas.sample("news.articles.requested.sample.json"));

        assertThat(published(false)).isEmpty();
    }

    @Test
    void readsOneRowMoreThanTheLimitAndMarksTheResponseTruncated() throws IOException {
        String request = ContractSchemas.sample("news.articles.requested.sample.json")
                .replace("\"maxArticles\": 300", "\"maxArticles\": 2");
        when(repository.findByRange(eq("TEST01"), any(), eq(SINCE), eq(UNTIL), eq(3))).thenReturn(rows(3, "요약"));

        answer(request);

        List<ArticlesPayload.Article> articles = published(true);
        // 최신 기사가 남는다.
        assertThat(articles).extracting(ArticlesPayload.Article::title).containsExactly("제목 0", "제목 1");
    }

    @Test
    void exactlyTheLimitIsNotTruncated() throws IOException {
        String request = ContractSchemas.sample("news.articles.requested.sample.json")
                .replace("\"maxArticles\": 300", "\"maxArticles\": 3");
        when(repository.findByRange(anyString(), any(), any(), any(), eq(4))).thenReturn(rows(3, "요약"));

        answer(request);

        published(false);
    }

    @Test
    void anEtfRequestAlsoReadsTheArticlesOfItsMembers() throws IOException {
        when(holdings.membersOf("TEST01")).thenReturn(Set.of("TEST02", "FAKE-B"));
        when(repository.findByRange(anyString(), any(), any(), any(), anyInt())).thenReturn(List.of());

        answer(ContractSchemas.sample("news.articles.requested.sample.json"));

        verify(repository).findByRange(eq("TEST01"), eq(Set.of("TEST02", "FAKE-B")), eq(SINCE), eq(UNTIL), anyInt());
    }

    @Test
    void capsTheRequestedLimit() throws IOException {
        String request = ContractSchemas.sample("news.articles.requested.sample.json")
                .replace("\"maxArticles\": 300", "\"maxArticles\": 1000000");
        when(repository.findByRange(anyString(), any(), any(), any(), anyInt())).thenReturn(List.of());

        answer(request);

        verify(repository).findByRange("TEST01", Set.of(), SINCE, UNTIL, ArticlesQuery.MAX_ARTICLES_CAP + 1);
    }

    @Test
    void dropsOlderArticlesOnceTheByteBudgetIsExceededSoTheMessageFitsTheBrokerLimit() throws IOException {
        // 한글 2000자 요약은 UTF-8로 약 6KB다. 150건이면 예산(800KB)을 넘는다.
        String longSummary = "가".repeat(2000);
        String request = ContractSchemas.sample("news.articles.requested.sample.json")
                .replace("\"maxArticles\": 300", "\"maxArticles\": 500");
        when(repository.findByRange(anyString(), any(), any(), any(), anyInt())).thenReturn(rows(150, longSummary));

        answer(request);

        List<ArticlesPayload.Article> articles = published(true);
        assertThat(articles).isNotEmpty().hasSizeLessThan(150);
        long bytes = articles.stream()
                .mapToLong(a -> JsonMapper.builder().build().writeValueAsBytes(a).length + 1).sum();
        assertThat(bytes).isLessThanOrEqualTo(ArticlesQuery.MAX_ARTICLES_BYTES);
        // 버려지는 쪽은 오래된 기사다. 가장 최신 기사는 남는다.
        assertThat(articles.get(0).title()).isEqualTo("제목 0");
    }

    @Test
    void withMarketWideMaxArticlesTheByteBudgetCutsTheMarketWidePartFirstAndKeepsStockArticles() throws IOException {
        // 한글 2000자 요약은 약 6KB라 종목 100건(약 600KB)은 예산(800KB) 안이고, 뒤에 붙는 시장 전체 100건은 중간에서 잘린다.
        String longSummary = "가".repeat(2000);
        var stock = IntStream.range(0, 100).mapToObj(i -> longRow("s" + i, longSummary, false)).toList();
        var market = IntStream.range(0, 100).mapToObj(i -> longRow("m" + i, longSummary, true)).toList();
        when(repository.findStockArticles(anyString(), any(), any(), any(), anyInt())).thenReturn(stock);
        when(repository.findMarketWideOnly(anyString(), any(), any(), any(), anyInt())).thenReturn(market);

        answer(marketWideRequest(100, 100));

        List<ArticlesPayload.Article> articles = published(true);
        assertThat(articles).hasSizeLessThan(200);
        assertThat(articles.subList(0, 100)).extracting(ArticlesPayload.Article::title)
                .containsExactlyElementsOf(stock.stream().map(ArticleQueryRepository.StoredArticle::title).toList());
        assertThat(articles.subList(100, articles.size())).extracting(ArticlesPayload.Article::marketWide)
                .containsOnly(true);
        long bytes = articles.stream()
                .mapToLong(a -> JsonMapper.builder().build().writeValueAsBytes(a).length + 1).sum();
        assertThat(bytes).isLessThanOrEqualTo(ArticlesQuery.MAX_ARTICLES_BYTES);
    }

    private static ArticleQueryRepository.StoredArticle longRow(String key, String summary, boolean marketWide) {
        return new ArticleQueryRepository.StoredArticle(
                String.format("%64s", key).replace(' ', '0'), "제목 " + key, summary, "news.example.com",
                "https://news.example.com/articles/" + key, NEWEST, marketWide);
    }

    private static final String RESEARCH_JOB_ID = "7d4f9b52-8e6a-4c7b-b2da-1f5e3c9d7b24";

    private static String researchRequest(int maxArticles) throws IOException {
        return ContractSchemas.sample("news.articles.requested.sample.json")
                .replace("\"maxArticles\": 300", "\"maxArticles\": " + maxArticles
                        + ", \"researchJobId\": \"" + RESEARCH_JOB_ID + "\"");
    }

    @Test
    void withAResearchJobIdOnlyThatJobsArticlesAreReadAndTheSymbolIsOnlyEchoed() throws IOException {
        when(repository.findByResearchJob(eq(UUID.fromString(RESEARCH_JOB_ID)), eq(SINCE), eq(UNTIL), eq(301)))
                .thenReturn(rows(2, "요약"));

        answer(researchRequest(300));

        verify(repository, never()).findByRange(anyString(), any(), any(), any(), anyInt());
        List<ArticlesPayload.Article> articles = published(false);
        assertThat(articles).extracting(ArticlesPayload.Article::title).containsExactly("제목 0", "제목 1");
    }

    @Test
    void researchJobQueryKeepsTheSameLimitAndTruncationRules() throws IOException {
        when(repository.findByResearchJob(any(), eq(SINCE), eq(UNTIL), eq(3))).thenReturn(rows(3, "요약"));

        answer(researchRequest(2));

        List<ArticlesPayload.Article> articles = published(true);
        assertThat(articles).extracting(ArticlesPayload.Article::title).containsExactly("제목 0", "제목 1");
    }

    @Test
    void requestWithoutAResearchJobIdStillReadsBySymbol() throws IOException {
        when(repository.findByRange(anyString(), any(), any(), any(), anyInt())).thenReturn(List.of());

        answer(ContractSchemas.sample("news.articles.requested.sample.json"));

        verify(repository).findByRange(eq("TEST01"), any(), eq(SINCE), eq(UNTIL), anyInt());
        verify(repository, never()).findByResearchJob(any(), any(), any(), anyInt());
    }

    @Test
    void malformedResearchJobIdIsRejectedWithoutQueryingOrAnswering() throws IOException {
        String request = researchRequest(300).replace(RESEARCH_JOB_ID, "not-a-uuid");

        assertThatThrownBy(() -> answer(request)).isInstanceOf(IllegalArgumentException.class);

        verifyNoInteractions(repository);
    }

    @Test
    void invalidRequestIsRejectedWithoutQueryingOrAnswering() throws IOException {
        String zeroLimit = ContractSchemas.sample("news.articles.requested.sample.json")
                .replace("\"maxArticles\": 300", "\"maxArticles\": 0");
        String reversedRange = ContractSchemas.sample("news.articles.requested.sample.json")
                .replace("\"since\": \"2026-10-19T16:00:31+09:00\"", "\"since\": \"2026-10-21T00:00:00+09:00\"");

        assertThatThrownBy(() -> answer(zeroLimit)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> answer(reversedRange)).isInstanceOf(IllegalArgumentException.class);

        verifyNoInteractions(repository);
    }

    @Test
    void doesNotAnswerWhenTheQueryFails() throws IOException {
        when(repository.findByRange(anyString(), any(), any(), any(), anyInt())).thenThrow(new IllegalStateException("db down"));

        assertThatThrownBy(() -> answer(ContractSchemas.sample("news.articles.requested.sample.json")))
                .isInstanceOf(IllegalStateException.class);
        assertThat(last).isNull();
    }
}
