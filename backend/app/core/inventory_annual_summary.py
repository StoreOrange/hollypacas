"""Read-only annual commercial activity; never changes quantities or valuation."""
from datetime import date, datetime, timedelta
from decimal import Decimal
import unicodedata
from sqlalchemy import func, case
from ..models.inventory import Producto, IngresoItem, IngresoInventario
from ..models.sales import VentaItem, VentaFactura
from ..models.returns import CustomerReturn

ZERO = Decimal('0')


def number(value):
    return Decimal(str(value or 0))


def alphabet(value):
    return ''.join(c for c in unicodedata.normalize('NFKD', value or '').casefold()
                   if not unicodedata.combining(c))


def sort_rows(rows, order):
    key = lambda r: (alphabet(r['descripcion']), alphabet(r['codigo']))
    if order == 'saldo_desc':
        return sorted(rows, key=lambda r: (-number(r['cantidad']), *key(r)))
    return sorted(rows, key=key)


def summarize(products, balances, sales, returns, receipts, as_of):
    result=[]
    for p in products:
        sale=sales.get(p.id, {}); returned=returns.get(p.id, {})
        quantity=number(sale.get('quantity'))-number(returned.get('quantity'))
        revenue=number(sale.get('revenue'))-number(returned.get('revenue'))
        stock=number(balances.get(p.id)); cost=number(p.costo_producto)
        received=receipts.get(p.id, {})
        if not (stock or quantity or revenue or number(received.get('quantity'))):
            continue
        last=sale.get('last'); last=last.date() if isinstance(last,datetime) else last
        first=received.get('first')
        if isinstance(first,str):first=date.fromisoformat(first)
        if isinstance(first,datetime):first=first.date()
        old=(as_of-first).days>=90 if first else None
        risk=stock>0 and ((quantity<=0 and old is not False) or (last and (as_of-last).days>=90))
        reason='Sin ventas netas en 2026' if quantity<=0 else 'Sin venta hace '+str((as_of-last).days)+' días' if last else ''
        profit=revenue-quantity*cost if cost>0 else None
        result.append(dict(id=p.id,code=p.cod_producto,name=p.descripcion,stock=stock,
            sold=quantity,revenue=revenue,cost=cost,stock_cost=max(ZERO,stock)*max(ZERO,cost),
            profit=profit,margin=profit/revenue*100 if profit is not None and revenue>0 else None,
            last=last,risk=bool(risk),reason=reason))
    positive=[r for r in result if r['stock']>0]
    risky=[r for r in result if r['risk']]
    sold=[r for r in result if r['sold']>0]
    gains=[r for r in sold if r['profit'] is not None and r['profit']>0 and r['revenue']>0]
    total_cost=sum((r['stock_cost'] for r in positive),ZERO)
    risk_cost=sum((r['stock_cost'] for r in risky),ZERO)
    return dict(year=2026,as_of=as_of,evaluated=len(result),sold_count=len(sold),
        sold_pct=Decimal(len(sold))*100/len(result) if result else ZERO,
        units=sum((r['sold'] for r in result),ZERO),revenue=sum((r['revenue'] for r in result),ZERO),
        no_sales=sum(r['sold']<=0 for r in positive),risk_count=len(risky),risk_cost=risk_cost,
        risk_pct=risk_cost*100/total_cost if total_cost else ZERO,
        missing_cost=sum(r['cost']<=0 for r in result if r['stock']>0 or r['sold']>0),
        negative_stock=sum(r['stock']<0 for r in result),
        risks=sorted(risky,key=lambda r:(-r['stock_cost'],alphabet(r['name'])))[:3],
        best_sellers=sorted(sold,key=lambda r:(-r['revenue'],-r['sold'],r['id']))[:3],
        best_gains=sorted(gains,key=lambda r:(-r['profit'],-r['margin'],r['id']))[:3])


def build(db, warehouse_ids, balance_loader, today):
    start=datetime(2026,1,1);end=datetime(2027,1,1)
    products=db.query(Producto).filter(Producto.servicio_producto.is_not(True)).all() if warehouse_ids else []
    ids=[p.id for p in products]
    if not ids:
        return summarize([],{}, {},{}, {},min(today,date(2026,12,31)))
    balances=balance_loader(db,warehouse_ids,ids)
    stocks={p.id:sum((number(balances.get((p.id,b))) for b in warehouse_ids),ZERO) for p in products}
    # Allocate the exact net invoice amount over its items, including global discounts.
    totals=(db.query(VentaItem.factura_id.label('invoice'),func.sum(VentaItem.subtotal_cs).label('subtotal'))
        .join(VentaFactura,VentaFactura.id==VentaItem.factura_id)
        .filter(VentaFactura.bodega_id.in_(warehouse_ids),VentaFactura.fecha>=start,VentaFactura.fecha<end,
                func.upper(VentaFactura.estado)!='ANULADA').group_by(VentaItem.factura_id).subquery())
    allocated=case((totals.c.subtotal>0,VentaItem.subtotal_cs*VentaFactura.total_cs/func.nullif(totals.c.subtotal,0)),else_=0)
    sales={int(pid):dict(quantity=qty,revenue=revenue,last=last) for pid,qty,revenue,last in
        db.query(VentaItem.producto_id,func.sum(VentaItem.cantidad),func.sum(allocated),func.max(VentaFactura.fecha))
        .join(VentaFactura,VentaFactura.id==VentaItem.factura_id).join(totals,totals.c.invoice==VentaFactura.id)
        .group_by(VentaItem.producto_id).all()}
    returns={int(pid):dict(quantity=qty,revenue=revenue) for pid,qty,revenue in
        db.query(VentaItem.producto_id,func.sum(CustomerReturn.cantidad),func.sum(CustomerReturn.monto_cs))
        .join(CustomerReturn,CustomerReturn.item_id==VentaItem.id).join(VentaFactura,VentaFactura.id==CustomerReturn.factura_id)
        .filter(VentaFactura.bodega_id.in_(warehouse_ids),func.upper(VentaFactura.estado)!='ANULADA',
                CustomerReturn.created_at>=start,CustomerReturn.created_at<end).group_by(VentaItem.producto_id).all()}
    receipts={int(pid):dict(quantity=qty,first=first) for pid,qty,first in
        db.query(IngresoItem.producto_id,func.sum(case((IngresoInventario.fecha>=date(2026,1,1),IngresoItem.cantidad),else_=0)),func.min(IngresoInventario.fecha))
        .join(IngresoInventario,IngresoInventario.id==IngresoItem.ingreso_id)
        .filter(IngresoInventario.bodega_id.in_(warehouse_ids),IngresoInventario.fecha<date(2027,1,1))
        .group_by(IngresoItem.producto_id).all()}
    return summarize(products,stocks,sales,returns,receipts,min(today,date(2026,12,31)))
