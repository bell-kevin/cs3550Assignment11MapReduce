// 1. Find the total number of orders by each ship country

// Map function
var mapOrdersByCountry = function() {
  emit(this.ShipCountry, 1);
};

// Reduce function
var reduceOrdersByCountry = function(key, values) {
  return Array.sum(values);
};

// Execute MapReduce
db.orders.mapReduce(
  mapOrdersByCountry,
  reduceOrdersByCountry,
  {
    out: "orders_by_country"
  }
);

// To view the results
printjson(db.orders_by_country.find().toArray());


// 2. Find the total order amount by each ship country

// Map function
var mapTotalAmountByCountry = function() {
  var totalAmount = 0;
  this.OrderDetails.forEach(function(detail) {
    totalAmount += detail.UnitPrice * detail.Quantity;
  });
  emit(this.ShipCountry, totalAmount);
};

// Reduce function
var reduceTotalAmountByCountry = function(key, values) {
  return Array.sum(values);
};

// Execute MapReduce
db.orders.mapReduce(
  mapTotalAmountByCountry,
  reduceTotalAmountByCountry,
  {
    out: "total_amount_by_country"
  }
);

// To view the results
printjson(db.total_amount_by_country.find().toArray());


// 3. Find the total number of customers served by each shipper

// Map function
var mapCustomersByShipper = function() {
  emit(this.ShipVia, this.CustomerID);
};

// Reduce function
var reduceCustomersByShipper = function(key, values) {
  return values.filter((v, i, a) => a.indexOf(v) === i).length;
};

// Execute MapReduce
db.orders.mapReduce(
  mapCustomersByShipper,
  reduceCustomersByShipper,
  {
    out: "customers_by_shipper"
  }
);

// To view the results
printjson(db.customers_by_shipper.find().toArray());


// 4. Find the average freight amount charged by each shipper

// Map function
var mapFreightByShipper = function() {
  emit(this.ShipVia, { freight: this.Freight, count: 1 });
};

// Reduce function
var reduceFreightByShipper = function(key, values) {
  var reducedVal = { freight: 0, count: 0 };

  values.forEach(function(value) {
    reducedVal.freight += value.freight;
    reducedVal.count += value.count;
  });

  return reducedVal;
};

// Finalize function
var finalizeFreightByShipper = function(key, reducedVal) {
  return reducedVal.freight / reducedVal.count;
};

// Execute MapReduce
db.orders.mapReduce(
  mapFreightByShipper,
  reduceFreightByShipper,
  {
    out: "average_freight_by_shipper",
    finalize: finalizeFreightByShipper
  }
);

// To view the results
printjson(db.average_freight_by_shipper.find().toArray());
