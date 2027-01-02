package storagecontract

import (
	"fmt"
	"math/big"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

// These applications come from the Ipile core banking system. Callers only send
// requests: every decision and every fact is made by the rules.

// LedgerRules open accounts and post journals. An account cannot go below zero
// unless it is the bank's own.
var LedgerRules = []string{
	`{"rule":"open-account","on":"OpenAccount","id":"account",
	  "record":[{"__eventType":"AccountOpened","account":{"$":"event.account"},"balance":"0"}]}`,
	`{"rule":"journal-balances","on":"PostJournal","id":"journal",
	  "require":[{"debits equal credits":{"$equal":[{"$sum":"event.lines.debit"},{"$sum":"event.lines.credit"}]}}]}`,
	`{"rule":"line-amounts","on":"PostJournal","each":{"line":{"in":"event.lines"}},
	  "require":[{"debit is not negative":{"$at_most":[0,{"$":"line.debit"}]}},{"credit is not negative":{"$at_most":[0,{"$":"line.credit"}]}}]}`,
	`{"rule":"post-account","on":"PostJournal","each":{"line":{"in":"event.lines","by":"account"}},
	  "find":{"account":[{"__eventType":["AccountOpened","AccountPosted"],"account":{"$":"line.account"}}]},
	  "require":[{"enough money":{"$any":[
	    {"$at_most":[0,` + newBalance + `]},
	    {"$at_most":[{"$sum":"line.debit"},{"$sum":"line.credit"}]},
	    {"$equal":[{"$":"line.account"},"bank"]}]}}],
	  "record":[{"__eventType":"AccountPosted","journal":{"$":"event.journal"},"account":{"$":"line.account"},
	    "debit":{"$sum":"line.debit"},"credit":{"$sum":"line.credit"},"balance":` + newBalance + `}]}`,
}

const newBalance = `{"$subtract":[{"$add":[{"$":"account.balance"},{"$sum":"line.credit"}]},{"$sum":"line.debit"}]}`

const (
	repaymentStages = `["LoanRepaymentProposed","LoanRepaymentSubmitted","LoanRepaymentRejected","LoanRepaymentCancelled","LoanRepaymentAuthorized","LoanRepaymentUsed"]`
	findProposal    = `"proposal":[{"__eventType":"LoanRepaymentProposed","proposal":{"$":"event.proposal"}}]`
	findStage       = `"stage":[{"__eventType":` + repaymentStages + `,"proposal":{"$":"event.proposal"}}]`
	findLoan        = `"loan":[{"__eventType":["LoanStarted","LoanRepaid"],"loan":{"$":"proposal.loan"}}]`
	owed            = `{"$add":[{"$":"loan.interest"},{"$":"loan.principal"}]}`
	byMaker         = `{"$equal":[{"$":"proposal.by"},{"$":"event.by"}]}`
	toInterest      = `{"$min":[{"$":"proposal.amount"},{"$":"loan.interest"}]}`
)

func stageIs(stages ...string) string {
	var options []string
	for _, stage := range stages {
		options = append(options, `{"$equal":[{"$":"stage.__eventType"},"LoanRepayment`+stage+`"]}`)
	}
	return `{"$any":[` + strings.Join(options, ",") + `]}`
}

func recordStage(stage string) string {
	return `{"__eventType":"LoanRepayment` + stage + `","proposal":{"$":"event.proposal"},"loan":{"$":"proposal.loan"},"by":{"$":"event.by"}}`
}

// LoanRules take a loan repayment from its proposal, through approval by a second
// person, to the money: interest first, then principal. The last repayment
// settles the loan, and its portfolio counts one loan fewer.
var LoanRules = []string{
	`{"rule":"open-portfolio","on":"OpenPortfolio","id":"portfolio",
	  "record":[{"__eventType":"PortfolioOpened","portfolio":{"$":"event.portfolio"},"loans":0}]}`,
	`{"rule":"start-loan","on":"StartLoan","id":"loan",
	  "find":{"book":[{"__eventType":["PortfolioOpened","PortfolioCounted"],"portfolio":{"$":"event.portfolio"}}]},
	  "record":[{"__eventType":"LoanStarted","loan":{"$":"event.loan"},"portfolio":{"$":"event.portfolio"},"principal":{"$":"event.principal"},"interest":{"$":"event.interest"}},
	    {"__eventType":"PortfolioCounted","portfolio":{"$":"event.portfolio"},"loans":{"$add":[{"$":"book.loans"},1]}}]}`,
	`{"rule":"propose","on":"ProposeLoanRepayment","id":"proposal",
	  "find":{"loan":[{"__eventType":["LoanStarted","LoanRepaid"],"loan":{"$":"event.loan"}}],
	    "stage":[{"__eventType":` + repaymentStages + `,"loan":{"$":"event.loan"}}]},
	  "require":[{"loan exists":{"$equal":[{"$":"loan.loan"},{"$":"event.loan"}]}},
	    {"no other repayment is open":{"$not":` + stageIs("Proposed", "Submitted", "Authorized") + `}},
	    {"amount is positive":{"$less_than":[0,{"$":"event.amount"}]}},
	    {"amount is owed":{"$at_most":[{"$":"event.amount"},` + owed + `]}}],
	  "record":[{"__eventType":"LoanRepaymentProposed","proposal":{"$":"event.proposal"},"loan":{"$":"event.loan"},"amount":{"$":"event.amount"},"by":{"$":"event.by"}}]}`,
	`{"rule":"submit","on":"SubmitLoanRepayment","find":{` + findProposal + `,` + findStage + `},
	  "require":[{"stage allows it":` + stageIs("Proposed") + `},{"only the maker submits":` + byMaker + `}],
	  "record":[` + recordStage("Submitted") + `]}`,
	`{"rule":"cancel","on":"CancelLoanRepayment","find":{` + findProposal + `,` + findStage + `},
	  "require":[{"stage allows it":` + stageIs("Proposed", "Submitted") + `},{"only the maker cancels":` + byMaker + `}],
	  "record":[` + recordStage("Cancelled") + `]}`,
	`{"rule":"reject","on":"RejectLoanRepayment","find":{` + findProposal + `,` + findStage + `},
	  "require":[{"stage allows it":` + stageIs("Submitted") + `},{"checker is not the maker":{"$not":` + byMaker + `}}],
	  "record":[` + recordStage("Rejected") + `]}`,
	`{"rule":"authorize","on":"AuthorizeLoanRepayment","find":{` + findLoan + `,` + findProposal + `,` + findStage + `},
	  "require":[{"stage allows it":` + stageIs("Submitted") + `},{"checker is not the maker":{"$not":` + byMaker + `}},
	    {"amount is still owed":{"$at_most":[{"$":"proposal.amount"},` + owed + `]}}],
	  "record":[` + recordStage("Authorized") + `]}`,
	`{"rule":"repay","on":"RepayLoan","id":"proposal","find":{` + findLoan + `,` + findProposal + `,` + findStage + `},
	  "require":[{"repayment is authorized":` + stageIs("Authorized") + `}],
	  "record":[` + recordStage("Used") + `,
	    {"__eventType":"LoanRepaid","loan":{"$":"proposal.loan"},"interest":{"$subtract":[{"$":"loan.interest"},` + toInterest + `]},
	     "principal":{"$subtract":[{"$":"loan.principal"},{"$subtract":[{"$":"proposal.amount"},` + toInterest + `]}]}}]}`,
	`{"rule":"settle","on":"RepayLoan","find":{` + findProposal + `,` + findLoan + `,
	    "start":[{"__eventType":"LoanStarted","loan":{"$":"proposal.loan"}}],
	    "book":[{"__eventType":["PortfolioOpened","PortfolioCounted"],"portfolio":{"$":"start.portfolio"}}]},
	  "when":{"$equal":[{"$":"proposal.amount"},` + owed + `]},
	  "record":[{"__eventType":"LoanSettled","loan":{"$":"proposal.loan"}},
	    {"__eventType":"PortfolioCounted","portfolio":{"$":"start.portfolio"},"loans":{"$subtract":[{"$":"book.loans"},1]}}]}`,
}

// DebtFunctions are what the rules of a debt calculate with. Both the interest of
// a day and the split of a payment are the application's own.
var DebtFunctions = []string{
	dailyInterest(365),
	`{"function":"pay-oldest","of":["amount","parts"],"is":{"$fold":{"in":{"$":"parts"},"as":"part",
	  "start":{"left":{"$":"amount"},"parts":[]},
	  "next":{"$let":{"paid":{"$min":[{"$":"so_far.left"},{"$":"part.owed"}]}},"in":{
	    "left":{"$subtract":[{"$":"so_far.left"},{"$":"paid"}]},
	    "parts":{"$append":[{"$":"so_far.parts"},{"$set":[{"$":"part"},"owed",{"$subtract":[{"$":"part.owed"},{"$":"paid"}]}]}]}}}}}}`,
}

func dailyInterest(daysInYear int) string {
	return fmt.Sprintf(`{"function":"daily-interest","of":["principal","rate"],
	  "is":{"$round":[{"$divide":[{"$multiply":[{"$":"principal"},{"$":"rate"}]},%d]},2,"half_even"]}}`, daysInYear)
}

const debtParts = `"parts":{"list_of":{"fields":{"number":{"is":"whole","at_least":1},"owed":{"is":"decimal","places":2,"at_least":"0"}}}}`

// DebtTypes give every event of the application its form.
var DebtTypes = []string{
	`{"type":"OpenDebt","fields":{"debt":{"is":"text","at_least":1},"from":{"is":"date"},` + debtParts + `}}`,
	`{"type":"RateSet","fields":{"from":{"is":"date"},"rate":{"is":"decimal","places":3,"at_least":"0"}}}`,
	`{"type":"EarnInterest","fields":{"debt":{"is":"text"},"day":{"is":"date"}}}`,
	`{"type":"PayDebt","fields":{"debt":{"is":"text"},"payment":{"is":"text"},"amount":{"is":"decimal","places":2}},
	  "require":[{"payment is not the debt":{"$not":{"$equal":[{"$":"event.payment"},{"$":"event.debt"}]}}}]}`,
	`{"type":"DebtChanged","fields":{"debt":{"is":"text"},"interest":{"is":"decimal","places":2},` + debtParts + `,"next":{"is":"date"},
	  "journal":{"is":"uuid","version":7,"optional":true},"at":{"is":"moment"},"previous":{"is":"moment","optional":true}}}`,
	`{"type":"JournalPosted","fields":{"journal":{"is":"uuid","version":7},"payment":{"is":"text"},"interest":{"is":"decimal"},"principal":{"is":"decimal"}}}`,
}

// DebtRules earn interest day by day at the rate that is known for the day, and
// split payments: interest first, then the oldest part of the principal.
var DebtRules = []string{
	`{"rule":"open-debt","on":"OpenDebt","id":"debt",
	  "record":[{"__eventType":"DebtChanged","debt":{"$":"event.debt"},"at":{"$":"event.__dateCreated"},"interest":"0.00","parts":{"$":"event.parts"},"next":{"$":"event.from"}}]}`,
	`{"rule":"earn","on":"EarnInterest",
	  "find":{"now":[{"__eventType":"DebtChanged","debt":{"$":"event.debt"}}],
	    "rate":[{"__eventType":"RateSet","from":{"$at_most":{"$":"event.day"}}}]},
	  "require":[{"days follow each other":{"$equal":[{"$":"now.next"},{"$":"event.day"}]}}],
	  "record":[{"__eventType":"DebtChanged","debt":{"$":"event.debt"},"at":{"$":"event.__dateCreated"},"previous":{"$":"now.__dateCreated"},"parts":{"$":"now.parts"},"next":{"$add_days":[{"$":"event.day"},1]},
	    "interest":{"$add":[{"$":"now.interest"},{"$call":["daily-interest",{"$sum":"now.parts.owed"},{"$":"rate.rate"}]}]}}]}`,
	`{"rule":"pay","on":"PayDebt","id":"payment",
	  "find":{"now":[{"__eventType":"DebtChanged","debt":{"$":"event.debt"}}]},
	  "let":{"journal":{"$new_id":"uuid"},"to_interest":{"$min":[{"$":"event.amount"},{"$":"now.interest"}]},
	    "split":{"$call":["pay-oldest",{"$subtract":[{"$":"event.amount"},{"$":"to_interest"}]},{"$":"now.parts"}]}},
	  "require":[{"something is paid":{"$less_than":[0,{"$":"event.amount"}]}},{"not more than owed":{"$equal":[{"$":"split.left"},0]}}],
	  "record":[{"__eventType":"DebtChanged","debt":{"$":"event.debt"},"at":{"$":"event.__dateCreated"},"previous":{"$":"now.__dateCreated"},"parts":{"$":"split.parts"},"next":{"$":"now.next"},"journal":{"$":"journal"},
	      "interest":{"$subtract":[{"$":"now.interest"},{"$":"to_interest"}]}},
	    {"__eventType":"JournalPosted","journal":{"$":"journal"},"payment":{"$":"event.payment"},"interest":{"$":"to_interest"},"principal":{"$subtract":[{"$":"event.amount"},{"$":"to_interest"}]}}]}`,
}

// application drives one application in an empty boundary.
type application struct {
	*testing.T
	saver    orisun.EventsSaver
	reader   orisun.EventsRetriever
	boundary string
	rng      *rand.Rand
	accepted int
	refused  int
}

// start defines the rules under random names, because the order of names must
// not affect any outcome.
func (a *application) start(definitions []string, functions ...string) {
	a.Helper()
	for _, function := range functions {
		_, _, err := a.save(orisun.FunctionDefinedEventType, function)
		require.NoError(a, err)
	}
	for i, order := range a.rng.Perm(len(definitions)) {
		_, rest, _ := strings.Cut(definitions[order], ",")
		_, _, err := a.save(orisun.RuleDefinedEventType, fmt.Sprintf(`{"rule":"%03d-%d",%s`, a.rng.Intn(1000), i, rest))
		require.NoError(a, err)
	}
}

func (a *application) save(eventType, data string) (string, int64, error) {
	return a.saver.SavePrepared(a.Context(), orisun.PreparedEventBatch{{EventType: eventType, DataJSON: data, MetadataJSON: `{}`}}, a.boundary, nil)
}

// send checks one outcome. An accepted request is sometimes sent again, which
// must succeed at the same position and store nothing if it has an id.
func (a *application) send(want, hasID bool, eventType string, fields map[string]any) {
	a.Helper()
	data, err := json.Marshal(fields)
	require.NoError(a, err)
	commit, last, err := a.save(eventType, string(data))
	if !want {
		require.Equal(a, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%s %s: %v", eventType, data, err)
		a.refused++
		return
	}
	require.NoError(a, err, "%s %s", eventType, data)
	a.accepted++
	if hasID && a.rng.Intn(3) == 0 {
		before := a.latestPosition()
		againCommit, againLast, err := a.save(eventType, string(data))
		require.NoError(a, err)
		require.Equal(a, []any{commit, last}, []any{againCommit, againLast})
		require.Equal(a, before, a.latestPosition())
	}
}

func (a *application) latestPosition() orisun.Position {
	events, err := a.reader.GetBatch(a.Context(), &orisun.GetEventsRequest{Boundary: a.boundary, Count: 1, Direction: orisun.Direction_DESC})
	require.NoError(a, err)
	require.Len(a, events, 1)
	return orisun.Position{CommitPosition: events[0].CommitPosition, PreparePosition: events[0].PreparePosition}
}

// latest reads a field of the latest matching event, as an application would.
func (a *application) latest(field, key, value string, eventTypes ...string) string {
	a.Helper()
	var criteria []orisun.ReadCriterion
	for _, eventType := range eventTypes {
		criteria = append(criteria, orisun.ReadCriterion{Tags: []orisun.ReadTag{{Key: "__eventType", Value: eventType}, {Key: key, Value: value}}})
	}
	found, err := a.reader.GetLatestByCriteria(a.Context(), orisun.LatestByCriteriaQuery{Boundary: a.boundary, Criteria: criteria})
	require.NoError(a, err)
	var newest *orisun.ReadEvent
	for i := range found.Matches {
		match := &found.Matches[i]
		if match.Found && (newest == nil || match.Event.PreparePosition > newest.PreparePosition) {
			newest = &match.Event
		}
	}
	require.NotNil(a, newest)
	var fields map[string]any
	require.NoError(a, json.Unmarshal([]byte(newest.Data), &fields))
	return fmt.Sprint(fields[field])
}

// Ledger posts random journals and compares every outcome and balance with
// plain bookkeeping. The boundary must be empty.
func Ledger(t *testing.T, saver orisun.EventsSaver, reader orisun.EventsRetriever, boundary string, seed int64) {
	t.Helper()
	a := &application{T: t, saver: saver, reader: reader, boundary: boundary, rng: rand.New(rand.NewSource(seed))}
	a.start(LedgerRules)
	line := func(account string, debit, credit int) map[string]any {
		return map[string]any{"account": account, "debit": fmt.Sprint(debit), "credit": fmt.Sprint(credit)}
	}
	balances := map[string]int{"bank": -60, "a": 20, "b": 20, "c": 20}
	for _, account := range []string{"bank", "a", "b", "c"} {
		a.send(true, true, "OpenAccount", map[string]any{"account": account})
	}
	a.send(true, true, "PostJournal", map[string]any{"journal": "start", "lines": []any{line("bank", 60, 0), line("a", 0, 20), line("b", 0, 20), line("c", 0, 20)}})
	a.send(false, false, "PostJournal", map[string]any{"journal": "start", "lines": []any{line("a", 0, 0)}})
	a.send(false, false, "PostJournal", map[string]any{"journal": "x", "lines": []any{line("bank", 1, 0), line("unknown", 0, 1)}})
	a.send(false, false, "AccountPosted", map[string]any{"account": "a", "balance": "1000"})

	for journal := range 250 {
		var lines []any
		change := map[string]int{}
		valid, total := true, 0
		add := func(account string, debit, credit int) {
			lines = append(lines, line(account, debit, credit))
			change[account] += credit - debit
			total += credit - debit
			valid = valid && debit >= 0 && credit >= 0
		}
		for range 1 + a.rng.Intn(4) {
			amount, account := a.rng.Intn(26), string(rune('a'+a.rng.Intn(3)))
			if a.rng.Intn(2) == 0 {
				add(account, amount, 0)
			} else {
				add(account, 0, amount)
			}
		}
		if a.rng.Intn(100) < 85 {
			add([]string{"bank", "a", "b"}[a.rng.Intn(3)], max(total, 0), max(-total, 0))
		}
		if a.rng.Intn(10) == 0 {
			add("a", -1, -1)
		}
		valid = valid && total == 0
		for account, by := range change {
			valid = valid && (account == "bank" || by >= 0 || balances[account]+by >= 0)
		}
		a.rng.Shuffle(len(lines), func(i, j int) { lines[i], lines[j] = lines[j], lines[i] })
		a.send(valid, true, "PostJournal", map[string]any{"journal": fmt.Sprint(journal), "lines": lines})
		if valid {
			for account, by := range change {
				balances[account] += by
			}
			for account, balance := range balances {
				require.Equal(t, fmt.Sprint(balance), a.latest("balance", "account", account, "AccountOpened", "AccountPosted"))
			}
		}
	}
	require.Greater(t, min(a.accepted, a.refused), 60)
}

// LoanRepayments runs random repayment requests by two people and compares every
// outcome with a plain state machine. The boundary must be empty.
func LoanRepayments(t *testing.T, saver orisun.EventsSaver, reader orisun.EventsRetriever, boundary string, seed int64) {
	t.Helper()
	a := &application{T: t, saver: saver, reader: reader, boundary: boundary, rng: rand.New(rand.NewSource(seed))}
	a.start(LoanRules)
	const loans = 6
	a.send(true, true, "OpenPortfolio", map[string]any{"portfolio": "p"})
	type debt struct{ interest, principal int }
	debts := map[string]*debt{}
	for i := range loans {
		loan := fmt.Sprintf("loan-%d", i)
		debts[loan] = &debt{9, 100}
		a.send(true, true, "StartLoan", map[string]any{"loan": loan, "portfolio": "p", "principal": "100", "interest": "9"})
	}
	type proposal struct {
		loan, by, stage string
		amount          int
		repaidBy        string
	}
	proposals := map[string]*proposal{}
	var ids []string
	settled := 0
	steps := []struct {
		request string
		from    []string
		byMaker bool
		stage   string
	}{
		{"SubmitLoanRepayment", []string{"Proposed"}, true, "Submitted"},
		{"SubmitLoanRepayment", []string{"Proposed"}, true, "Submitted"},
		{"CancelLoanRepayment", []string{"Proposed", "Submitted"}, true, "Cancelled"},
		{"RejectLoanRepayment", []string{"Submitted"}, false, "Rejected"},
		{"AuthorizeLoanRepayment", []string{"Submitted"}, false, "Authorized"},
		{"AuthorizeLoanRepayment", []string{"Submitted"}, false, "Authorized"},
	}
	for range 900 {
		by := []string{"ann", "bob"}[a.rng.Intn(2)]
		if len(ids) == 0 || a.rng.Intn(10) < 3 {
			loan := fmt.Sprintf("loan-%d", a.rng.Intn(loans+1))
			owed := 0
			if d := debts[loan]; d != nil {
				owed = d.interest + d.principal
			}
			amount := a.rng.Intn(60)
			if a.rng.Intn(2) == 0 {
				amount = owed
			}
			id := fmt.Sprintf("proposal-%d", len(ids)-a.rng.Intn(2))
			next := &proposal{loan: loan, by: by, stage: "Proposed", amount: amount}
			want := debts[loan] != nil && amount > 0 && amount <= owed
			for _, other := range proposals {
				want = want && (other.loan != loan || !slices.Contains([]string{"Proposed", "Submitted", "Authorized"}, other.stage))
			}
			repeated := false
			if used := proposals[id]; used != nil {
				repeated = used.loan == loan && used.by == by && used.amount == amount
				want = repeated
			}
			a.send(want, true, "ProposeLoanRepayment", map[string]any{"proposal": id, "loan": loan, "amount": fmt.Sprint(amount), "by": by})
			if want && !repeated {
				proposals[id], ids = next, append(ids, id)
			}
			continue
		}
		id := ids[max(0, len(ids)-1-a.rng.Intn(loans))]
		current := proposals[id]
		request := map[string]any{"proposal": id, "by": by}
		if a.rng.Intn(4) == 0 {
			if current.repaidBy != "" {
				a.send(current.repaidBy == by, true, "RepayLoan", request)
				continue
			}
			want := current.stage == "Authorized"
			a.send(want, true, "RepayLoan", request)
			if !want {
				continue
			}
			current.stage, current.repaidBy = "Used", by
			d := debts[current.loan]
			toInterest := min(current.amount, d.interest)
			d.interest, d.principal = d.interest-toInterest, d.principal-(current.amount-toInterest)
			if d.interest+d.principal == 0 {
				settled++
			}
			require.Equal(t, fmt.Sprint(d.interest), a.latest("interest", "loan", current.loan, "LoanRepaid"))
			require.Equal(t, fmt.Sprint(d.principal), a.latest("principal", "loan", current.loan, "LoanRepaid"))
			require.Equal(t, fmt.Sprint(loans-settled), a.latest("loans", "portfolio", "p", "PortfolioCounted"))
			continue
		}
		step := steps[a.rng.Intn(len(steps))]
		want := slices.Contains(step.from, current.stage) && (current.by == by) == step.byMaker
		a.send(want, false, step.request, request)
		if want {
			current.stage = step.stage
		}
	}
	require.Greater(t, min(a.accepted, a.refused), 60)
	require.Positive(t, settled)
}

// Debts earns interest and takes payments at random, and compares every outcome
// with plain calculations. The boundary must be empty.
func Debts(t *testing.T, saver orisun.EventsSaver, reader orisun.EventsRetriever, boundary string, seed int64) {
	t.Helper()
	a := &application{T: t, saver: saver, reader: reader, boundary: boundary, rng: rand.New(rand.NewSource(seed))}
	a.start(DebtRules, DebtFunctions...)
	for _, defined := range DebtTypes {
		_, _, err := a.save(orisun.TypeDefinedEventType, defined)
		require.NoError(t, err)
	}
	cents := func(n int64) string { return fmt.Sprintf("%d.%02d", n/100, n%100) }
	day := func(n int) string {
		return time.Date(2024, 2, 20, 0, 0, 0, 0, time.UTC).AddDate(0, 0, n).Format(time.DateOnly)
	}
	type debt struct {
		next     int
		interest int64
		parts    []int64
	}
	debts := map[string]*debt{}
	for i := range 3 {
		name, next := fmt.Sprintf("debt-%d", i), &debt{next: i}
		var parts []any
		for part := range 2 + a.rng.Intn(4) {
			next.parts = append(next.parts, int64(a.rng.Intn(50_000_00)))
			parts = append(parts, map[string]any{"number": part + 1, "owed": cents(next.parts[part])})
		}
		debts[name] = next
		a.send(true, true, "OpenDebt", map[string]any{"debt": name, "from": day(i), "parts": parts})
	}
	type rate struct {
		from       int
		thousandth int64
	}
	var rates []rate
	daysInYear, payments := int64(365), 0
	for range 400 {
		name := fmt.Sprintf("debt-%d", a.rng.Intn(3))
		switch a.rng.Intn(40) {
		case 0:
			a.malformed("RateSet", map[string]any{"from": "2024-02-30", "rate": "0.1"}, map[string]string{"field": "from"})
		case 1:
			a.malformed("EarnInterest", map[string]any{"debt": name, "dya": day(1)}, map[string]string{"field": "dya"})
		case 2:
			a.malformed("PayDebt", map[string]any{"debt": name, "payment": "p", "amount": "1.005"}, map[string]string{"field": "amount"})
		case 3:
			a.malformed("PayDebt", map[string]any{"debt": name, "payment": name, "amount": "1"}, map[string]string{"requirement": "payment is not the debt"})
		}
		now := debts[name]
		switch pick := a.rng.Intn(20); {
		case pick == 0:
			// Not always in the order of their days: the latest that applies counts.
			next := rate{now.next + a.rng.Intn(20) - 5, int64(a.rng.Intn(400))}
			rates = append(rates, next)
			a.send(true, false, "RateSet", map[string]any{"from": day(next.from), "rate": fmt.Sprintf("0.%03d", next.thousandth)})
			continue
		case pick == 1:
			daysInYear = 725 - daysInYear
			a.send(true, false, orisun.FunctionDefinedEventType, functionFields(a, dailyInterest(int(daysInYear))))
			continue
		case pick < 14:
			on := now.next
			if a.rng.Intn(5) == 0 {
				on += a.rng.Intn(5) - 2
			}
			var applies *rate
			for i := range rates {
				if rates[i].from <= on {
					applies = &rates[i]
				}
			}
			want := on == now.next && applies != nil
			a.send(want, false, "EarnInterest", map[string]any{"debt": name, "day": day(on)})
			if !want {
				continue
			}
			principal := int64(0)
			for _, owed := range now.parts {
				principal += owed
			}
			now.interest += halfEven(principal*applies.thousandth, 1000*daysInYear)
			now.next++
		default:
			owed := now.interest
			for _, part := range now.parts {
				owed += part
			}
			amount := a.rng.Int63n(min(owed, 9_000_00) + 1)
			if a.rng.Intn(6) == 0 {
				amount = owed + a.rng.Int63n(3) - 1
			}
			want := amount > 0 && amount <= owed
			payments++
			payment := fmt.Sprint("payment-", payments)
			a.send(want, true, "PayDebt", map[string]any{"debt": name, "payment": payment, "amount": cents(max(amount, 0))})
			if !want {
				continue
			}
			toInterest := min(amount, now.interest)
			left := amount - toInterest
			now.interest -= toInterest
			for i := range now.parts {
				paid := min(left, now.parts[i])
				now.parts[i], left = now.parts[i]-paid, left-paid
			}
			journal := a.latest("journal", "debt", name, "DebtChanged")
			require.Len(t, journal, 36)
			require.Equal(t, payment, a.latest("payment", "journal", journal, "JournalPosted"))
			require.Equal(t, cents(toInterest), a.latest("interest", "journal", journal, "JournalPosted"))
			require.Equal(t, cents(amount-toInterest), a.latest("principal", "journal", journal, "JournalPosted"))
		}
		var parts []any
		for i, owed := range now.parts {
			parts = append(parts, map[string]any{"number": i + 1, "owed": cents(owed)})
		}
		require.Equal(t, fmt.Sprint(parts), a.latest("parts", "debt", name, "DebtChanged"))
		require.Equal(t, cents(now.interest), a.latest("interest", "debt", name, "DebtChanged"))
		require.Equal(t, day(now.next), a.latest("next", "debt", name, "DebtChanged"))
	}
	require.Greater(t, min(a.accepted, a.refused), 40)
}

// malformed sends an event that its type does not allow.
func (a *application) malformed(eventType string, fields map[string]any, wrong map[string]string) {
	a.Helper()
	data, err := json.Marshal(fields)
	require.NoError(a, err)
	before := a.latestPosition()
	_, _, err = a.save(eventType, string(data))
	var coded *statuscode.Error
	require.ErrorAs(a, err, &coded, "%s %s", eventType, data)
	require.Equal(a, statuscode.InvalidArgument, statuscode.CodeOf(err))
	require.Equal(a, statuscode.ReasonTypeViolation, coded.Reason())
	wrong["event_type"] = eventType
	require.Equal(a, wrong, coded.Metadata())
	require.Equal(a, before, a.latestPosition())
}

func functionFields(a *application, definition string) (fields map[string]any) {
	require.NoError(a, json.Unmarshal([]byte(definition), &fields))
	return fields
}

// halfEven divides positive numbers.
func halfEven(n, by int64) int64 {
	whole, rest := new(big.Int).QuoRem(big.NewInt(n), big.NewInt(by), new(big.Int))
	if twice := 2 * rest.Int64(); twice > by || (twice == by && whole.Bit(0) == 1) {
		whole.Add(whole, big.NewInt(1))
	}
	return whole.Int64()
}
