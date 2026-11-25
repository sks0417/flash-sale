// Flash sale: BUYERS users each try to buy once, all at the same moment.
// The first REPEAT_BUYERS users try a second time, which the gateway must reject.
import http from 'k6/http';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://gateway:8000';
const ITEM_ID = __ENV.ITEM_ID || 'ticket-1';
const BUYERS = parseInt(__ENV.BUYERS || '500', 10);
const REPEAT_BUYERS = parseInt(__ENV.REPEAT_BUYERS || '20', 10);

const accepted = new Counter('orders_accepted');
const soldOut = new Counter('orders_sold_out');
const duplicate = new Counter('orders_duplicate');
const unexpected = new Counter('orders_unexpected');

// 409 is a correct answer in a flash sale, not a failed request
http.setResponseCallback(http.expectedStatuses(202, 409));

export const options = {
  scenarios: {
    flash_sale: { executor: 'per-vu-iterations', vus: BUYERS, iterations: 1, maxDuration: '1m' },
  },
  thresholds: {
    orders_unexpected: ['count==0'],
  },
};

function buy(userId) {
  const res = http.post(
    `${BASE_URL}/orders`,
    JSON.stringify({ user_id: userId, item_id: ITEM_ID }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  const error = res.status === 409 ? res.json('error') : null;
  if (res.status === 202) accepted.add(1);
  else if (error === 'sold_out') soldOut.add(1);
  else if (error === 'duplicate') duplicate.add(1);
  else unexpected.add(1);
}

export default function () {
  const userId = `user-${__VU}`;
  buy(userId);
  if (__VU <= REPEAT_BUYERS) buy(userId);
}
