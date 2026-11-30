package io.github.ifnesi.kafcacheql.sql;

import net.sf.jsqlparser.expression.ExpressionVisitor;
import net.sf.jsqlparser.expression.ExpressionVisitorAdapter;
import net.sf.jsqlparser.expression.JsonExpression;
import net.sf.jsqlparser.expression.TrimFunction;
import net.sf.jsqlparser.expression.operators.relational.LikeExpression;

/** Traversal of SQLite operands that JSqlParser 5.4's default visitors omit. */
abstract class Expressions extends ExpressionVisitorAdapter<Void> {
    @Override public <S> Void visit(TrimFunction expression, S context) {
        return visitExpressions(expression, context, expression.getExpression(), expression.getFromExpression());
    }

    @Override public <S> Void visit(JsonExpression expression, S context) {
        return json(expression, this, context);
    }

    @Override public <S> Void visit(LikeExpression expression, S context) {
        return like(expression, this, context);
    }

    static <S> Void json(JsonExpression expression, ExpressionVisitor<Void> visitor, S context) {
        expression.getExpression().accept(visitor, context);
        for (var path : expression.getIdentList()) path.getKey().accept(visitor, context);
        return null;
    }

    static <S> Void like(LikeExpression expression, ExpressionVisitor<Void> visitor, S context) {
        expression.getLeftExpression().accept(visitor, context);
        expression.getRightExpression().accept(visitor, context);
        if (expression.getEscape() != null) expression.getEscape().accept(visitor, context);
        return null;
    }
}
