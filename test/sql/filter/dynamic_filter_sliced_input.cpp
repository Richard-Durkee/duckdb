#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"

using namespace duckdb;

// The chunks below need more rows than the smallest vector sizes hold.
#if STANDARD_VECTOR_SIZE >= 512

static vector<idx_t> SelectRows(ClientContext &context, const Expression &filter, DataChunk &chunk) {
	ExpressionExecutor executor(context, filter);
	SelectionVector sel(STANDARD_VECTOR_SIZE);
	const auto count = executor.SelectExpression(chunk, sel);
	vector<idx_t> rows;
	for (idx_t i = 0; i < count; i++) {
		rows.push_back(sel.get_index(i));
	}
	return rows;
}

// SQL only evaluates a dynamic filter on a single constant row, where reading the wrong index does not
// matter. Readers that evaluate the wrapped expression on whole chunks themselves reach this path.
TEST_CASE("Dynamic filter reads the selected rows of a sliced input", "[filter]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &context = *con.context;

	auto filter_data = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_LESSTHAN, Value::BIGINT(50));
	filter_data->SetValue(Value::BIGINT(50));
	auto column = make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0U);
	auto dynamic_filter = CreateDynamicFilterExpression(filter_data, LogicalType::BIGINT, column->Copy());

	DataChunk chunk;
	chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});

	SECTION("dictionary input") {
		const vector<int64_t> values {10, 20, 80, 90};
		SelectionVector reverse(values.size());
		for (idx_t i = 0; i < values.size(); i++) {
			chunk.data[0].SetValue(i, Value::BIGINT(values[i]));
			reverse.set_index(i, values.size() - i - 1);
		}
		chunk.SetChildCardinality(values.size());
		chunk.Slice(reverse, values.size());

		REQUIRE(SelectRows(context, *dynamic_filter, chunk) == vector<idx_t> {2, 3});
	}

	SECTION("second child of OR") {
		auto filter = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR);
		filter->GetChildrenMutable().push_back(
		    ExpressionFilter::CreateNullCheckExpression(std::move(column), ExpressionType::OPERATOR_IS_NULL));
		filter->GetChildrenMutable().push_back(std::move(dynamic_filter));

		const vector<Value> values {Value(LogicalType::BIGINT), Value::BIGINT(10), Value::BIGINT(90),
		                            Value(LogicalType::BIGINT), Value::BIGINT(20)};
		for (idx_t i = 0; i < values.size(); i++) {
			chunk.data[0].SetValue(i, values[i]);
		}
		chunk.SetChildCardinality(values.size());

		auto rows = SelectRows(context, *filter, chunk);
		std::sort(rows.begin(), rows.end());
		REQUIRE(rows == vector<idx_t> {0, 1, 3, 4});
	}
}

#endif
