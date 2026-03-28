package simpledb.execution;

import simpledb.common.Type;
import simpledb.storage.Field;
import simpledb.storage.IntField;
import simpledb.storage.Tuple;
import simpledb.storage.TupleDesc;
import simpledb.storage.TupleIterator;

import java.util.*;

/**
 * Knows how to compute some aggregate over a set of IntFields.
 */
public class IntegerAggregator implements Aggregator {

    private static final long serialVersionUID = 1L;
    private int gbfield;
    private Type gbfieldtype;
    private int afield;
    private Op what;
    private Map<Field, Integer> aggregateValues;
    private Map<Field, Integer> countValues;

    /**
     * Aggregate constructor
     * 
     * @param gbfield
     *            the 0-based index of the group-by field in the tuple, or
     *            NO_GROUPING if there is no grouping
     * @param gbfieldtype
     *            the type of the group by field (e.g., Type.INT_TYPE), or null
     *            if there is no grouping
     * @param afield
     *            the 0-based index of the aggregate field in the tuple
     * @param what
     *            the aggregation operator
     */

    public IntegerAggregator(int gbfield, Type gbfieldtype, int afield, Op what) {
        // some code goes here
        this.gbfield = gbfield;
        this.gbfieldtype = gbfieldtype;
        this.afield = afield;
        this.what = what;
        this.aggregateValues = new HashMap<>();
        this.countValues = new HashMap<>();
    }

    /**
     * Merge a new tuple into the aggregate, grouping as indicated in the
     * constructor
     * 
     * @param tup
     *            the Tuple containing an aggregate field and a group-by field
     */
    public void mergeTupleIntoGroup(Tuple tup) {
        // some code goes here
        Field groupVal = (gbfield == NO_GROUPING) ? null : tup.getField(gbfield);
        IntField aggField = (IntField) tup.getField(afield);
        int newVal = aggField.getValue();

        aggregateValues.putIfAbsent(groupVal, (what == Op.MIN) ? Integer.MAX_VALUE : 0);
        countValues.putIfAbsent(groupVal, 0);

        int currentAgg = aggregateValues.get(groupVal);
        int currentCount = countValues.get(groupVal);

        switch (what) {
            case COUNT:
                aggregateValues.put(groupVal, currentAgg + 1);
                break;
            case SUM:
                aggregateValues.put(groupVal, currentAgg + newVal);
                break;
            case AVG:
                aggregateValues.put(groupVal, currentAgg + newVal);
                countValues.put(groupVal, currentCount + 1);
                break;
            case MIN:
                aggregateValues.put(groupVal, Math.min(currentAgg, newVal));
                break;
            case MAX:
                aggregateValues.put(groupVal, Math.max(currentAgg, newVal));
                break;
        }
    }

    /**
     * Create a OpIterator over group aggregate results.
     * 
     * @return a OpIterator whose tuples are the pair (groupVal, aggregateVal)
     *         if using group, or a single (aggregateVal) if no grouping. The
     *         aggregateVal is determined by the type of aggregate specified in
     *         the constructor.
     */
    public OpIterator iterator() {
        // some code goes here
        List<Tuple> results = new ArrayList<>();;
        TupleDesc td = (gbfield == NO_GROUPING) ?
                new TupleDesc(new Type[]{Type.INT_TYPE}) :
                new TupleDesc(new Type[]{gbfieldtype, Type.INT_TYPE});

        for (Map.Entry<Field, Integer> entry : aggregateValues.entrySet()) {
            Tuple tuple = new Tuple(td);
            int value = (what == Op.AVG) ? entry.getValue() / countValues.get(entry.getKey()) : entry.getValue();

            if (gbfield == NO_GROUPING) {
                tuple.setField(0, new IntField(value));
            } else {
                tuple.setField(0, entry.getKey());
                tuple.setField(1, new IntField(value));
            }
            results.add(tuple);
        }
        return new TupleIterator(td, results);
    }
}
