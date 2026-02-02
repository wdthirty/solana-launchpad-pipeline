import { createClient } from '@supabase/supabase-js';
import { loadConfig } from './src/lib/config/index.js';

async function queryToken() {
  const config = loadConfig();
  const supabase = createClient(config.supabase.url, config.supabase.serviceRoleKey);

  const { data, error } = await supabase
    .from('tokens')
    .select('address, symbol, name, pool_address, damm_v2_pool_address, quote_token')
    .eq('address', 'B2s5k7pK73wYn66icFUnzFos1ZBMHTcjp5M58WP8EVRY')
    .single();

  if (error) {
    console.error('Error:', error);
  } else if (data) {
    console.log(JSON.stringify(data, null, 2));
  } else {
    console.log('Token not found');
  }
}

queryToken();
