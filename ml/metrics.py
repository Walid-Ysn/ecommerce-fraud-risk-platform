"""Métriques (numpy, indépendantes de Spark, donc testables)."""
import numpy as np

COST_FN = 10.0  # hypothèse métier : une fraude manquée coûte 10 fois
COST_FP = 1.0   # plus qu'une vérification inutile


def confusion(y, pred) -> dict:
    y, pred = np.asarray(y, bool), np.asarray(pred, bool)
    return {"tp": int((y & pred).sum()), "fp": int((~y & pred).sum()),
            "fn": int((y & ~pred).sum()), "tn": int((~y & ~pred).sum())}


def classification(y, pred) -> dict:
    c = confusion(y, pred)
    precision = c["tp"] / (c["tp"] + c["fp"]) if c["tp"] + c["fp"] else 0.0
    recall = c["tp"] / (c["tp"] + c["fn"]) if c["tp"] + c["fn"] else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"precision": precision, "recall": recall, "f1": f1, **c}


def pr_curve(y, score):
    """Précision et rappel à chaque seuil distinct (ex aequo groupés)."""
    y, score = np.asarray(y, float), np.asarray(score, float)
    order = np.argsort(-score, kind="stable")
    y, score = y[order], score[order]
    last = np.r_[np.diff(score) != 0, True]
    tp = np.cumsum(y)[last]
    n = np.arange(1, len(y) + 1)[last]
    return tp / n, tp / max(y.sum(), 1), score[last]


def pr_auc(y, score) -> float:
    """Précision moyenne (aire sous la courbe précision-rappel, en escalier)."""
    precision, recall, _ = pr_curve(y, score)
    return float(np.sum(np.diff(np.r_[0.0, recall]) * precision))


def roc_auc(y, score) -> float:
    y = np.asarray(y, bool)
    ranks = __import__("pandas").Series(score).rank().to_numpy()
    pos, neg = y.sum(), (~y).sum()
    if not pos or not neg:
        return float("nan")
    return float((ranks[y].sum() - pos * (pos + 1) / 2) / (pos * neg))


def best_threshold(y, score) -> float:
    """Seuil minimisant le coût COST_FN*FN + COST_FP*FP (sur la validation)."""
    precision, recall, thresholds = pr_curve(y, score)
    total = float(np.sum(y))
    tp = recall * total
    fp = np.divide(tp, precision, out=np.zeros_like(tp), where=precision > 0) - tp
    cost = COST_FN * (total - tp) + COST_FP * fp
    return float(thresholds[int(np.argmin(cost))])


def all_metrics(y, score, threshold: float) -> dict:
    m = classification(y, np.asarray(score) >= threshold)
    m.update(pr_auc=pr_auc(y, score), roc_auc=roc_auc(y, score), threshold=threshold,
             cost=COST_FN * m["fn"] + COST_FP * m["fp"])
    return m
