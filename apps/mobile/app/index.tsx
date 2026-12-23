import { Redirect } from 'expo-router';
import React from 'react';

import { isSignedIn } from '../src/connection/machine';
import { useConnection } from '../src/state/ConnectionProvider';

export default function Index(): React.JSX.Element {
  const { state } = useConnection();
  return <Redirect href={isSignedIn(state) ? '/(tabs)' : '/connect'} />;
}
