"""Portable CPU tree evaluation for a verified forest bundle."""


def tree_value(tree, row):
    left, right, feature, threshold, value = tree
    node = 0
    while left[node] != -1:
        node = left[node] if row[feature[node]] <= threshold[node] else right[node]
    return value[node]


def predict_forest(forest, rows):
    return [
        max(0, sum(tree_value(tree, row) for tree in forest) / len(forest)) * capacity
        for row, capacity in rows
    ]
