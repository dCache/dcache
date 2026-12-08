import { useEffect } from 'react'
import { useAuthStore } from './store/authStore.ts'
import { LoginForm } from './components/LoginForm.tsx'
import { TopBar } from './components/TopBar.tsx'
import { FileList } from './components/FileList.tsx'
import { takeReturnPath } from "./store/authStore.ts";
import {useNavigate} from "react-router";

function App() {
    const user = useAuthStore(state => state.user);
    const authError = useAuthStore(state => state.error);
    const passiveAuth = useAuthStore(state => state.passiveAuth);
    const logout = useAuthStore(state => state.logout);
    const navigate = useNavigate();

    useEffect(() => {
        passiveAuth();
    }, []);

    useEffect(() => {
        if (user?.status === "AUTHENTICATED") {
            const path = takeReturnPath();
            if (path && path.startsWith("/") && !path.startsWith("//")) {
                navigate(path, {replace: true});
            }
        }
    }, [user, navigate]);

    if (authError) return <p>Auth check failed: {authError.message}</p>;
    if (user === null) return (
        <>
            <TopBar />
            <LoginForm />
        </>
    );
    if (user.status === 'ANONYMOUS') return (
        <>
            <TopBar />
            <p>ANONYMOUS USER</p>
            <LoginForm />
            {/*placeholder.
            When user is anonymous the login button should be in some top bar that will be added later*/}
        </>
    );
    return (
        <>
            <TopBar account={{ username: user.username, onLogout: logout }} />
            <FileList />
        </>
    );
}

export default App
