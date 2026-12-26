'use strict';

exports.triple = async (context, { n }) => ({ n: n * 3, method: context.method });
